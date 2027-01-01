#!/usr/bin/env python3
# =============================================================================
# Cadastral Parcels API
# =============================================================================
# Backend API for managing cadastral parcels and polygon selection

import os
import sys
import logging
import hmac
from flask import Flask, request, jsonify, g, Blueprint
from flask_cors import CORS
from typing import Dict, Any, List, Optional
import psycopg2
from psycopg2.extras import RealDictCursor, Json
import json
from datetime import datetime
import requests
import hashlib
from shapely.geometry import box, shape

# Orion-LD client wrapper (nkz-platform-sdk SyncOrionClient)
from app.orion_client import CONTEXT_URL, get_entity, get_orion_client

# Add parent directories to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'common'))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'task-queue'))
# Also add current directory and common/task-queue if running in Docker
sys.path.insert(0, os.path.dirname(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

# Gateway-signature middleware: every user route requires X-Auth-Signature.
from auth_middleware import assert_configured, require_auth, get_current_user, get_current_tenant

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Never start unable to verify the gateway signature.
assert_configured()

app = Flask(__name__)
_cors_origins = [o.strip() for o in os.getenv('CORS_ORIGINS', 'http://localhost:3000,http://localhost:5173').split(',') if o.strip()]
CORS(app, origins=_cors_origins, supports_credentials=True)

# Configuration
POSTGRES_URL = os.getenv('POSTGRES_URL', 'postgresql://postgres:postgres@postgresql-service:5432/nekazari')
# Entity Manager URL (for NDVI job creation)
ENTITY_MANAGER_URL = os.getenv('ENTITY_MANAGER_URL', 'http://entity-manager-service:5000')

@app.route('/health', methods=['GET'])
def health():
    """Health check endpoint"""
    return jsonify({'status': 'healthy', 'service': 'cadastral-api'}), 200

# Create Blueprint for API routes with prefix
api_bp = Blueprint('api', __name__, url_prefix='/api/cadastral-api')

# =============================================================================
# Orion-LD Synchronization Endpoint
# =============================================================================

# Entity-manager client — sole write path for AgriParcel
try:
    from entity_client import create_parcel as em_create_parcel
except ImportError:
    logger.warning("entity_client not available — entity-manager writes disabled")
    def em_create_parcel(*args, **kwargs): return None


# Import cadastral clients and region router
try:
    from region_router import get_region, get_region_for_bbox
    from catastro_clients import (
        SpanishStateCatastroClient,
        NavarraCatastroClient,
        EuskadiCatastroClient
    )
except ImportError:
    logger.error("Failed to import region_router or catastro_clients")
    def get_region(lat, lon): return 'spain'  # Fallback
    def get_region_for_bbox(bbox): return 'spain'
    SpanishStateCatastroClient = None
    NavarraCatastroClient = None
    EuskadiCatastroClient = None

# Import cache service for Redis caching
try:
    from cache_service import get_cache
    _cache = get_cache()
    logger.info(f"Cache service initialized: available={_cache.is_available}")
except ImportError:
    logger.warning("Cache service not available, caching disabled")
    _cache = None

def _notify_unauthorized() -> bool:
    """Flag-gated auth for the Orion notification receiver (two-phase rollout)."""
    require = os.getenv("NOTIFY_REQUIRE_INTERNAL_SECRET", "").lower() in (
        "1", "true", "yes", "on"
    )
    if not require:
        return False
    secret = os.getenv("INTERNAL_SERVICE_SECRET", "")
    provided = request.headers.get("X-Internal-Service-Secret", "")
    return not (secret and hmac.compare_digest(provided, secret))


@api_bp.route('/orion/notify', methods=['POST'])
def orion_notification():
    """Receive NGSI-LD subscription notifications about AgriParcel changes.

    Called by Orion-LD when an AgriParcel is created/updated/deleted
    via the entity-manager. Maintains the local read-model in PostGIS.
    """
    if _notify_unauthorized():
        return jsonify({'error': 'Unauthorized'}), 401

    data = request.json
    if not data or 'data' not in data:
        return jsonify({'error': 'Invalid notification'}), 400

    tenant_id = request.headers.get('NGSILD-Tenant', 'default')
    logger.info("Received Orion notification for tenant %s (%d entities)",
                tenant_id, len(data['data']))

    for entity in data['data']:
        # NGSI-LD entity with potentially expanded attribute names
        entity_id = entity.get('id', '')
        parcel_id = entity_id.split(':')[-1] if entity_id else None
        if not parcel_id:
            continue

        # Extract location — may be short name or expanded URI
        location = entity.get('location') or entity.get('https://uri.etsi.org/ngsi-ld/location', {})
        if isinstance(location, dict):
            geo_value = location.get('value') or location
        else:
            geo_value = None

        # Check for deletion notification
        deleted = entity.get('deleted', False) or entity.get('https://uri.etsi.org/ngsi-ld/deleted', False)

        if deleted:
            _delete_parcel_from_cache(tenant_id, parcel_id)
            logger.info("Deleted parcel %s from cache", parcel_id)
        else:
            _cache_parcel(tenant_id, parcel_id, geo_value, entity)
            logger.info("Cached parcel %s", parcel_id)

    return jsonify({'received': len(data.get('data', []))}), 200


def _ngsi_val(attr: Any) -> Any:
    """Extract the value from an NGSI-LD attribute (short or expanded URI form)."""
    if isinstance(attr, dict):
        return attr.get('value')
    return attr


def _cache_parcel(tenant_id: str, parcel_id: str, geometry: Any, entity: dict) -> None:
    """Store a parcel in the local cache/read-model."""
    if not geometry or not isinstance(geometry, dict):
        logger.warning("Cannot cache parcel %s: invalid or missing geometry", parcel_id)
        return

    # Extract attributes with @context-expanded name fallback
    orion_entity_id = entity.get('id') or f'urn:ngsi-ld:AgriParcel:{parcel_id}'

    def _get_attr(*names):
        for name in names:
            val = entity.get(name)
            if val is not None:
                return _ngsi_val(val)
        return None

    category = _get_attr('category', 'https://uri.etsi.org/ngsi-ld/category') or 'cadastral'
    cadastral_ref = _get_attr('cadastralReference', 'https://uri.etsi.org/ngsi-ld/cadastralReference')
    municipality = _get_attr('municipality', 'https://uri.etsi.org/ngsi-ld/municipality') or 'unknown'
    province = _get_attr('province', 'https://uri.etsi.org/ngsi-ld/province') or 'unknown'
    crop_type = _get_attr('cropType', 'https://uri.etsi.org/ngsi-ld/cropType') or 'unknown'

    try:
        conn = psycopg2.connect(POSTGRES_URL)
        cur = conn.cursor()
        geometry_json = json.dumps(geometry)
        cur.execute("""
            INSERT INTO cadastral_parcels (
                orion_entity_id, tenant_id, geometry,
                category, cadastral_reference,
                municipality, province, crop_type,
                updated_at
            )
            VALUES (%s, %s, ST_SetSRID(ST_GeomFromGeoJSON(%s), 4326),
                    %s, %s,
                    %s, %s, %s,
                    NOW())
            ON CONFLICT (orion_entity_id)
            DO UPDATE SET
                geometry = ST_SetSRID(ST_GeomFromGeoJSON(%s), 4326),
                category = %s,
                cadastral_reference = %s,
                municipality = %s,
                province = %s,
                crop_type = %s,
                updated_at = NOW()
        """, (
            orion_entity_id, tenant_id, geometry_json,
            category, cadastral_ref,
            municipality, province, crop_type,
            geometry_json,
            category, cadastral_ref,
            municipality, province, crop_type,
        ))
        conn.commit()
        cur.close()
        conn.close()
    except Exception as exc:
        logger.error("Failed to cache parcel %s: %s", parcel_id, exc)


def _delete_parcel_from_cache(tenant_id: str, parcel_id: str) -> None:
    """Remove a parcel from the local cache."""
    try:
        conn = psycopg2.connect(POSTGRES_URL)
        cur = conn.cursor()
        cur.execute(
            "DELETE FROM cadastral_parcels WHERE tenant_id = %s AND orion_entity_id = %s",
            (tenant_id, f'urn:ngsi-ld:AgriParcel:{parcel_id}')
        )
        conn.commit()
        cur.close()
        conn.close()
    except Exception as exc:
        logger.error("Failed to delete parcel %s: %s", parcel_id, exc)


@api_bp.route('/parcels', methods=['GET'])
@require_auth
def list_parcels():
    """List all parcels for current tenant"""
    try:
        # Try to get tenant_id from Flask g (Keycloak auth) or request.environ (fallback)
        from flask import g
        tenant_id = getattr(g, 'tenant_id', None) or getattr(g, 'tenant', None) or request.environ.get('tenant_id')
        
        # Connect to database
        conn = psycopg2.connect(POSTGRES_URL)
        cur = conn.cursor(cursor_factory=RealDictCursor)
        
        # Get parcels for tenant
        cur.execute("""
            SELECT 
                id,
                cadastral_reference,
                municipality,
                province,
                crop_type,
                area_hectares,
                ST_AsGeoJSON(geometry) as geometry,
                ndvi_enabled,
                analytics_enabled,
                is_active,
                created_at
            FROM cadastral_parcels
            WHERE tenant_id = %s AND is_active = true
            ORDER BY created_at DESC
        """, (tenant_id,))
        
        parcels = cur.fetchall()
        cur.close()
        conn.close()
        
        # Convert to JSON
        result = []
        for p in parcels:
            parcel_dict = dict(p)
            # Parse geometry JSON
            if parcel_dict.get('geometry'):
                parcel_dict['geometry'] = json.loads(parcel_dict['geometry'])
            result.append(parcel_dict)
        
        return jsonify({'parcels': result}), 200
        
    except Exception as e:
        logger.error(f"Error listing parcels: {e}")
        return jsonify({'error': 'Internal server error'}), 500


@api_bp.route('/parcels/parquet', methods=['GET'])
@require_auth
def get_parcels_parquet():
    """Get tenant parcels as GeoParquet (fast, compressed).
    
    Replaces the GeoJSON endpoint for large datasets.
    Frontend can read Parquet directly via @nekazari/geo-utils.
    """
    from flask import Response as _FlaskResponse
    try:
        tenant_id = getattr(g, 'tenant_id', None) or getattr(g, 'tenant', None) or request.environ.get('tenant_id')
        
        conn = psycopg2.connect(POSTGRES_URL)
        cur = conn.cursor(cursor_factory=RealDictCursor)
        
        cur.execute("""
            SELECT 
                id,
                cadastral_reference,
                municipality,
                province,
                crop_type,
                area_hectares,
                ST_AsGeoJSON(geometry) as geometry,
                ndvi_enabled,
                analytics_enabled,
                is_active,
                created_at
            FROM cadastral_parcels
            WHERE tenant_id = %s AND is_active = true
            ORDER BY created_at DESC
        """, (tenant_id,))
        
        rows = cur.fetchall()
        cur.close()
        conn.close()
        
        if not rows:
            return jsonify({'error': 'No parcels found'}), 404
        
        # Build GeoJSON FeatureCollection
        features = []
        for row in rows:
            geom = json.loads(row['geometry']) if row.get('geometry') else None
            props = {}
            for key in ('id', 'cadastral_reference', 'municipality', 'province',
                        'crop_type', 'area_hectares', 'ndvi_enabled',
                        'analytics_enabled', 'is_active', 'created_at'):
                if key in row:
                    val = row[key]
                    if hasattr(val, 'isoformat'):
                        val = val.isoformat()
                    props[key] = val
            features.append({
                'type': 'Feature',
                'geometry': geom,
                'properties': props,
            })
        
        feature_collection = {
            'type': 'FeatureCollection',
            'features': features,
        }
        
        from app.parquet_service import geojson_to_parquet
        parquet_bytes = geojson_to_parquet(feature_collection)
        if not parquet_bytes:
            return jsonify({'error': 'Conversion failed'}), 500
        
        return _FlaskResponse(
            parquet_bytes,
            mimetype='application/vnd.apache.parquet',
            headers={'Content-Disposition': f'attachment; filename=parcels_{tenant_id}.parquet'},
        )
        
    except Exception as e:
        logger.error(f"Error generating parquet: {e}")
        return jsonify({'error': 'Internal server error'}), 500


@api_bp.route('/parcels', methods=['POST'])
@require_auth
def create_parcel():
    """Create a new cadastral parcel"""
    try:
        # Try to get tenant_id from Flask g (Keycloak auth) or request.environ (fallback)
        from flask import g
        tenant_id = getattr(g, 'tenant_id', None) or getattr(g, 'tenant', None) or request.environ.get('tenant_id')
        user_id = getattr(g, 'user_id', None) or request.environ.get('user_id')
        data = request.json
        
        # Validate required fields
        required_fields = ['municipality', 'province', 'crop_type', 'geometry']
        for field in required_fields:
            if field not in data:
                return jsonify({'error': f'Missing required field: {field}'}), 400
        
        # Validate geometry
        geometry = data.get('geometry')
        if not geometry:
            return jsonify({'error': 'Missing required field: geometry'}), 400
        
        if not isinstance(geometry, dict):
            return jsonify({'error': 'Invalid geometry format. Expected object'}), 400
        
        if geometry.get('type') != 'Polygon':
            return jsonify({'error': f'Invalid geometry type. Expected Polygon, got {geometry.get("type")}'}), 400
        
        if 'coordinates' not in geometry:
            return jsonify({'error': 'Missing coordinates in geometry'}), 400
        
        coordinates = geometry.get('coordinates')
        if not isinstance(coordinates, list) or len(coordinates) == 0:
            return jsonify({'error': 'Invalid coordinates format. Expected non-empty array'}), 400
        
        if not isinstance(coordinates[0], list) or len(coordinates[0]) < 3:
            return jsonify({'error': 'Invalid polygon coordinates. Need at least 3 points'}), 400
        
        # Build NGSI-LD entity for entity-manager (primary write path)
        import time as _time
        cadastral_ref = data.get('cadastral_reference') or data.get('name') or (
            'MANUAL-' + str(int(_time.time()))
        )
        ngsi_ld_entity = {
            'id': f'urn:ngsi-ld:AgriParcel:{cadastral_ref}',
            'type': 'AgriParcel',
            'location': {
                'type': 'GeoProperty',
                'value': geometry,
            },
            'cadastralReference': {
                'type': 'Property',
                'value': cadastral_ref,
            },
            'municipality': {
                'type': 'Property',
                'value': data['municipality'],
            },
            'province': {
                'type': 'Property',
                'value': data['province'],
            },
            'cropType': {
                'type': 'Property',
                'value': data['crop_type'],
            },
            'description': {
                'type': 'Property',
                'value': data.get('notes', ''),
            },
            'category': {
                'type': 'Property',
                'value': 'cadastral',
            },
        }
        if CONTEXT_URL:
            ngsi_ld_entity['@context'] = CONTEXT_URL

        # ---- Primary write: entity-manager (SoT) ----
        em_id = em_create_parcel(tenant_id, ngsi_ld_entity, user_id or 'anonymous')
        if not em_id:
            logger.error('entity-manager create failed — refusing PostGIS-only fallback')
            return jsonify({'error': 'Failed to create parcel in entity-manager'}), 502

        # SIGPAC enclosures (best effort, background; skipped outside Spain)
        try:
            from app.sigpac_routes import trigger_refresh
            trigger_refresh(tenant_id, em_id if str(em_id).startswith('urn:')
                            else f'urn:ngsi-ld:AgriParcel:{em_id}', geometry)
        except Exception as exc:
            logger.warning('SIGPAC trigger failed for %s: %s', em_id, exc)

        # ---- Secondary write: local PostGIS read-model ----
        conn = None
        cur = None
        try:
            conn = psycopg2.connect(POSTGRES_URL)
            cur = conn.cursor(cursor_factory=RealDictCursor)
            
            # Set tenant context for RLS
            cur.execute("SELECT set_config('app.current_tenant', %s, false)", (tenant_id,))
            
            geometry_json = json.dumps(geometry)
            cur.execute("""
            INSERT INTO cadastral_parcels (
                tenant_id,
                cadastral_reference,
                municipality,
                province,
                crop_type,
                geometry,
                area_hectares,
                selected_by_user_id,
                notes,
                orion_entity_id
            ) VALUES (
                %s, %s, %s, %s, %s,
                ST_GeomFromGeoJSON(%s),
                ST_Area(ST_GeomFromGeoJSON(%s)::geography) / 10000,
                %s,
                %s,
                %s
            )
            RETURNING id, area_hectares
        """, (
            tenant_id,
            cadastral_ref,
            data['municipality'],
            data['province'],
            data['crop_type'],
            geometry_json,
            geometry_json,  # Calculate area from geometry
            user_id,
            data.get('notes'),
            em_id,  # orion_entity_id from entity-manager
        ))
            
            result = cur.fetchone()
            parcel_id = result['id'] if result else em_id or cadastral_ref
            area_hectares = float(result['area_hectares']) if result and result.get('area_hectares') else None
            conn.commit()
            cur.close()
            conn.close()
            
            logger.info(f"Created parcel {parcel_id} for tenant {tenant_id} (area: {area_hectares} ha)")
            return jsonify({
                'id': parcel_id,
                'area_hectares': area_hectares,
                'orion_entity_id': em_id,
                'message': 'Parcel created successfully'
            }), 201
            
        except psycopg2.IntegrityError as e:
            logger.error(f"Integrity error creating parcel: {e}")
            if conn:
                conn.rollback()
            return jsonify({'error': 'Parcel already exists for this tenant'}), 409
        except psycopg2.Error as e:
            logger.error(f"PostgreSQL error creating parcel: {e}", exc_info=True)
            if conn:
                conn.rollback()
            error_msg = str(e)
            if 'geometry' in error_msg.lower() or 'st_geomfromgeojson' in error_msg.lower():
                return jsonify({'error': f'Invalid geometry format: {error_msg}'}), 400
            return jsonify({'error': f'Database error: {error_msg}'}), 500
        except Exception as e:
            logger.error(f"Error creating parcel: {e}", exc_info=True)
            if conn:
                conn.rollback()
            return jsonify({'error': f'Failed to create parcel: {str(e)}'}), 500
    except Exception as e:
        logger.error(f"Unexpected error in create_parcel: {e}", exc_info=True)
        return jsonify({'error': f'Unexpected error: {str(e)}'}), 500

@api_bp.route('/parcels/<parcel_id>', methods=['GET'])
@require_auth
def get_parcel(parcel_id):
    """Get a specific parcel by ID"""
    try:
        # Try to get tenant_id from Flask g (Keycloak auth) or request.environ (fallback)
        tenant_id = getattr(g, 'tenant_id', None) or getattr(g, 'tenant', None) or request.environ.get('tenant_id')
        
        # Connect to database
        conn = psycopg2.connect(POSTGRES_URL)
        cur = conn.cursor(cursor_factory=RealDictCursor)
        
        # Set tenant context
        cur.execute("SELECT set_config('app.current_tenant', %s, false)", (tenant_id,))
        
        # Get parcel
        cur.execute("""
            SELECT 
                id,
                cadastral_reference,
                municipality,
                province,
                crop_type,
                area_hectares,
                ST_AsGeoJSON(geometry) as geometry,
                ST_AsGeoJSON(centroid) as centroid,
                ndvi_enabled,
                analytics_enabled,
                notes,
                tags,
                is_active,
                created_at,
                updated_at
            FROM cadastral_parcels
            WHERE id = %s
        """, (parcel_id,))
        
        parcel = cur.fetchone()
        cur.close()
        conn.close()
        
        if not parcel:
            return jsonify({'error': 'Parcel not found'}), 404
        
        # Convert to dict and parse geometry
        result = dict(parcel)
        if result.get('geometry'):
            result['geometry'] = json.loads(result['geometry'])
        if result.get('centroid'):
            result['centroid'] = json.loads(result['centroid'])
        
        return jsonify(result), 200
        
    except Exception as e:
        logger.error(f"Error getting parcel: {e}")
        return jsonify({'error': 'Internal server error'}), 500

# Parcel update and delete are owned by entity-manager (PATCH/DELETE
# /api/entities/parcels/{id}); the former direct read-model writes were removed
# to preserve the single-source-of-truth invariant.

@api_bp.route('/parcels/summary', methods=['GET'])
@require_auth
def get_summary():
    """Get summary statistics for tenant parcels"""
    try:
        # Try to get tenant_id from Flask g (Keycloak auth) or request.environ (fallback)
        tenant_id = getattr(g, 'tenant_id', None) or getattr(g, 'tenant', None) or request.environ.get('tenant_id')
        
        # Connect to database
        conn = psycopg2.connect(POSTGRES_URL)
        cur = conn.cursor(cursor_factory=RealDictCursor)
        
        # Set tenant context
        cur.execute("SELECT set_config('app.current_tenant', %s, false)", (tenant_id,))
        
        # Get summary
        cur.execute("""
            SELECT * FROM get_tenant_parcels_summary(%s)
        """, (tenant_id,))
        
        summary = cur.fetchone()
        cur.close()
        conn.close()
        
        if not summary:
            summary = {
                'total_parcels': 0,
                'total_area_ha': 0,
                'ndvi_enabled_parcels': 0,
                'ndvi_enabled_area_ha': 0,
                'crop_types': []
            }
        
        return jsonify(dict(summary)), 200
        
    except Exception as e:
        logger.error(f"Error getting summary: {e}")
        return jsonify({'error': 'Internal server error'}), 500

@api_bp.route('/parcels/check-cadastral', methods=['POST'])
@require_auth
def check_cadastral_reference():
    """Check if cadastral reference exists for tenant"""
    try:
        # Try to get tenant_id from Flask g (Keycloak auth) or request.environ (fallback)
        tenant_id = getattr(g, 'tenant_id', None) or getattr(g, 'tenant', None) or request.environ.get('tenant_id')
        data = request.json
        
        cadastral_ref = data.get('cadastral_reference')
        if not cadastral_ref:
            return jsonify({'error': 'Missing cadastral_reference'}), 400
        
        # Connect to database
        conn = psycopg2.connect(POSTGRES_URL)
        cur = conn.cursor(cursor_factory=RealDictCursor)
        
        # Set tenant context
        cur.execute("SELECT set_config('app.current_tenant', %s, false)", (tenant_id,))
        
        # Check if exists
        cur.execute("""
            SELECT EXISTS(
                SELECT 1 FROM cadastral_parcels 
                WHERE tenant_id = %s 
                AND cadastral_reference = %s
                AND is_active = true
            ) as exists
        """, (tenant_id, cadastral_ref))
        
        exists = cur.fetchone()['exists']
        cur.close()
        conn.close()
        
        return jsonify({'exists': exists}), 200
        
    except Exception as e:
        logger.error(f"Error checking cadastral: {e}")
        return jsonify({'error': 'Internal server error'}), 500

@api_bp.route('/parcels/<parcel_id>/request-ndvi', methods=['POST'])
@require_auth
def request_ndvi_processing(parcel_id):
    """Request NDVI processing for a parcel"""
    try:
        # Try to get tenant_id from Flask g (Keycloak auth) or request.environ (fallback)
        tenant_id = getattr(g, 'tenant_id', None) or getattr(g, 'tenant', None) or request.environ.get('tenant_id')
        data = request.json or {}
        acquisition_date = data.get('date')  # Optional date override
        
        # Connect to database
        conn = psycopg2.connect(POSTGRES_URL)
        cur = conn.cursor(cursor_factory=RealDictCursor)
        
        # Set tenant context
        cur.execute("SELECT set_config('app.current_tenant', %s, false)", (tenant_id,))
        
        # Verify parcel exists and get geometry
        cur.execute("""
            SELECT 
                id,
                ST_AsGeoJSON(geometry) as geometry,
                ndvi_enabled
            FROM cadastral_parcels
            WHERE id = %s
        """, (parcel_id,))
        
        parcel = cur.fetchone()
        if not parcel:
            return jsonify({'error': 'Parcel not found'}), 404
        
        # Check if NDVI processing is enabled for this parcel
        if not parcel.get('ndvi_enabled', True):
            return jsonify({'error': 'NDVI processing is disabled for this parcel'}), 400
        
        # Get geometry for the entity-manager request
        geometry_json = json.loads(parcel.get('geometry', '{}')) if parcel.get('geometry') else None
        
        # Get Orion entity ID if available
        cur.execute("""
            SELECT orion_entity_id
            FROM cadastral_parcels
            WHERE id = %s
        """, (parcel_id,))
        orion_result = cur.fetchone()
        orion_entity_id = orion_result.get('orion_entity_id') if orion_result else None
        
        cur.close()
        conn.close()
        
        # Forward request to entity-manager
        # Entity-manager acts as orchestrator and will handle the NDVI job creation
        try:
            # Get authorization token from request
            auth_header = request.headers.get('Authorization', '')
            
            # Prepare request to entity-manager
            entity_manager_payload = {
                'parcelId': orion_entity_id if orion_entity_id else str(parcel_id),
                'geometry': geometry_json,
            }
            
            # Add optional parameters
            if acquisition_date:
                entity_manager_payload['date'] = acquisition_date
            if data.get('timeRange'):
                entity_manager_payload['timeRange'] = data.get('timeRange')
            if data.get('resolution'):
                entity_manager_payload['resolution'] = data.get('resolution')
            if data.get('satellite'):
                entity_manager_payload['satellite'] = data.get('satellite')
            if data.get('maxCloudCoverage'):
                entity_manager_payload['maxCloudCoverage'] = data.get('maxCloudCoverage')
            
            # Call entity-manager to create NDVI job
            entity_manager_headers = {
                'Authorization': auth_header,
                'X-Source-Module': 'catastro-spain',
                'Content-Type': 'application/json'
            }
            
            entity_manager_response = requests.post(
                f'{ENTITY_MANAGER_URL}/ndvi/jobs',
                json=entity_manager_payload,
                headers=entity_manager_headers,
                timeout=10
            )
            
            if entity_manager_response.status_code in [200, 202]:
                entity_manager_data = entity_manager_response.json()
                logger.info(f"NDVI job created via entity-manager for parcel {parcel_id} (tenant: {tenant_id}, job: {entity_manager_data.get('job', {}).get('id')})")
                
                return jsonify({
                    'message': 'NDVI processing request submitted',
                    'parcel_id': parcel_id,
                    'job_id': entity_manager_data.get('job', {}).get('id'),
                    'status': entity_manager_data.get('job', {}).get('status', 'queued'),
                    'task_type': 'ndvi_processing'
                }), 202
            else:
                error_msg = entity_manager_response.text or 'Unknown error'
                logger.error(f"Entity-manager returned error {entity_manager_response.status_code}: {error_msg}")
                return jsonify({
                    'error': 'Failed to create NDVI job',
                    'details': error_msg
                }), entity_manager_response.status_code
                
        except requests.exceptions.RequestException as e:
            logger.error(f"Error calling entity-manager for NDVI job: {e}")
            return jsonify({
                'error': 'Failed to communicate with entity-manager',
                'details': str(e)
            }), 503
        
    except Exception as e:
        logger.error(f"Error requesting NDVI processing: {e}")
        return jsonify({'error': 'Internal server error'}), 500

@api_bp.route('/parcels/batch-request-ndvi', methods=['POST'])
@require_auth
def batch_request_ndvi():
    """Request NDVI processing for multiple parcels"""
    try:
        # Try to get tenant_id from Flask g (Keycloak auth) or request.environ (fallback)
        tenant_id = getattr(g, 'tenant_id', None) or getattr(g, 'tenant', None) or request.environ.get('tenant_id')
        data = request.json
        
        parcel_ids = data.get('parcel_ids', [])
        if not parcel_ids:
            return jsonify({'error': 'No parcel_ids provided'}), 400
        
        # Connect to database
        conn = psycopg2.connect(POSTGRES_URL)
        cur = conn.cursor(cursor_factory=RealDictCursor)
        
        # Set tenant context
        cur.execute("SELECT set_config('app.current_tenant', %s, false)", (tenant_id,))
        
        # Get parcel IDs that exist and have NDVI enabled
        cur.execute("""
            SELECT id
            FROM cadastral_parcels
            WHERE id = ANY(%s) AND ndvi_enabled = true
        """, (parcel_ids,))
        
        # Get full parcel data for valid parcels
        cur.execute("""
            SELECT id, ST_AsGeoJSON(geometry) as geometry, orion_entity_id
            FROM cadastral_parcels
            WHERE id = ANY(%s) AND ndvi_enabled = true
        """, (parcel_ids,))
        
        valid_parcels_data = cur.fetchall()
        cur.close()
        conn.close()
        
        # Get authorization token from request
        auth_header = request.headers.get('Authorization', '')
        
        # Forward each valid parcel to entity-manager
        successful_jobs = []
        failed_jobs = []
        
        for parcel_data in valid_parcels_data:
            parcel_id = parcel_data['id']
            geometry_json = json.loads(parcel_data.get('geometry', '{}')) if parcel_data.get('geometry') else None
            orion_entity_id = parcel_data.get('orion_entity_id')
            
            try:
                entity_manager_payload = {
                    'parcelId': orion_entity_id if orion_entity_id else str(parcel_id),
                    'geometry': geometry_json,
                }
                
                # Add optional parameters from request
                if data.get('timeRange'):
                    entity_manager_payload['timeRange'] = data.get('timeRange')
                if data.get('resolution'):
                    entity_manager_payload['resolution'] = data.get('resolution')
                if data.get('satellite'):
                    entity_manager_payload['satellite'] = data.get('satellite')
                if data.get('maxCloudCoverage'):
                    entity_manager_payload['maxCloudCoverage'] = data.get('maxCloudCoverage')
                
                entity_manager_headers = {
                    'Authorization': auth_header,
                    'X-Source-Module': 'catastro-spain',
                    'Content-Type': 'application/json'
                }
                
                entity_manager_response = requests.post(
                    f'{ENTITY_MANAGER_URL}/ndvi/jobs',
                    json=entity_manager_payload,
                    headers=entity_manager_headers,
                    timeout=10
                )
                
                if entity_manager_response.status_code in [200, 202]:
                    entity_manager_data = entity_manager_response.json()
                    successful_jobs.append({
                        'parcel_id': parcel_id,
                        'job_id': entity_manager_data.get('job', {}).get('id'),
                        'status': entity_manager_data.get('job', {}).get('status', 'queued')
                    })
                else:
                    failed_jobs.append({
                        'parcel_id': parcel_id,
                        'error': entity_manager_response.text or f"HTTP {entity_manager_response.status_code}"
                    })
                    
            except requests.exceptions.RequestException as e:
                logger.error(f"Error calling entity-manager for parcel {parcel_id}: {e}")
                failed_jobs.append({
                    'parcel_id': parcel_id,
                    'error': str(e)
                })
        
        logger.info(f"Batch NDVI processing: {len(successful_jobs)} successful, {len(failed_jobs)} failed (tenant: {tenant_id})")
        
        return jsonify({
            'message': 'Batch NDVI processing request completed',
            'requested': len(parcel_ids),
            'valid': len(valid_parcels_data),
            'successful': len(successful_jobs),
            'failed': len(failed_jobs),
            'jobs': successful_jobs,
            'errors': failed_jobs
        }), 202 if successful_jobs else 207  # 207 Multi-Status if some failed
        
    except Exception as e:
        logger.error(f"Error requesting batch NDVI: {e}")
        return jsonify({'error': 'Internal server error'}), 500

@api_bp.route('/parcels/query-by-coordinates', methods=['POST'])
@require_auth
def query_by_coordinates():
    """
    Query cadastral parcel by coordinates (reverse geocoding).
    
    This endpoint:
    1. Determines the geographic region (Navarra/Euskadi/Spain)
    2. Routes to the appropriate cadastral service
    3. Returns cadastral information if found
    
    Request body:
    {
        "longitude": float,
        "latitude": float,
        "srs": "4326" (optional, default WGS84)
    }
    
    Response (200):
    {
        "cadastralReference": str,
        "municipality": str,
        "province": str,
        "address": str,
        "coordinates": {"lon": float, "lat": float},
        "region": "spain" | "navarra" | "euskadi"
    }
    
    Response (501):
    {
        "error": "Not implemented",
        "region": "navarra" | "euskadi",
        "message": "Cadastral service for this region not yet implemented"
    }
    
    Response (404):
    {
        "error": "Parcel not found",
        "message": "No cadastral parcel found at the given coordinates"
    }
    """
    try:
        data = request.get_json(silent=True)
        if not data:
            return jsonify({'error': 'Request body required'}), 400
        
        longitude = data.get('longitude')
        latitude = data.get('latitude')
        srs = data.get('srs', '4326')  # Default to WGS84
        
        if longitude is None or latitude is None:
            return jsonify({'error': 'longitude and latitude are required'}), 400
        
        try:
            longitude = float(longitude)
            latitude = float(latitude)
        except (ValueError, TypeError):
            return jsonify({'error': 'longitude and latitude must be valid numbers'}), 400
        
        # Validate coordinate ranges (rough bounds for Spain)
        if not (-10 <= longitude <= 5) or not (35 <= latitude <= 45):
            return jsonify({
                'error': 'Coordinates out of valid range',
                'message': 'Coordinates must be within Spain bounds'
            }), 400
        
        # Check cache first (if available)
        if _cache and _cache.is_available:
            cached_data = _cache.get_by_coordinates(latitude, longitude)
            if cached_data:
                logger.info(f"Cache HIT for ({longitude}, {latitude})")
                return jsonify(cached_data), 200
            logger.debug(f"Cache MISS for ({longitude}, {latitude})")
        
        # Determine region
        region = get_region(latitude, longitude)
        logger.info(f"Query coordinates ({longitude}, {latitude}) -> region: {region}")
        
        # Route to appropriate service
        if region == 'spain':
            # Spanish State Catastre (DGC)
            if not SpanishStateCatastroClient:
                return jsonify({
                    'error': 'Service unavailable',
                    'message': 'Spanish State Catastro client not initialized'
                }), 503
            
            client = SpanishStateCatastroClient()
            cadastral_data = client.query_by_coordinates(longitude, latitude, srs)
            
            # Ensure consistent response structure
            if cadastral_data:
                # Ensure all required fields exist (even if None)
                cadastral_data.setdefault('cadastralReference', None)
                cadastral_data.setdefault('municipality', None)
                cadastral_data.setdefault('province', None)
                cadastral_data.setdefault('address', None)
                cadastral_data.setdefault('coordinates', {'lon': longitude, 'lat': latitude})
                cadastral_data.setdefault('geometry', None)  # Explicitly set to None if missing
                cadastral_data['region'] = region
                
                # Cache successful response
                if _cache and _cache.is_available:
                    _cache.set_by_coordinates(latitude, longitude, cadastral_data)
                
                return jsonify(cadastral_data), 200
            else:
                # Return consistent structure even when not found (for graceful frontend degradation)
                return jsonify({
                    'cadastralReference': None,
                    'municipality': None,
                    'province': None,
                    'address': None,
                    'coordinates': {'lon': longitude, 'lat': latitude},
                    'geometry': None,
                    'region': region,
                    'error': 'Parcel not found',
                    'message': 'No cadastral parcel found at the given coordinates'
                }), 404
        
        elif region == 'navarra':
            # Use Navarra WFS client
            if not NavarraCatastroClient:
                return jsonify({
                    'error': 'Service unavailable',
                    'region': region,
                    'message': 'Navarra cadastral client not available'
                }), 503
            
            client = NavarraCatastroClient()
            cadastral_data = client.query_by_coordinates(longitude, latitude, srs)
            
            # Ensure consistent response structure
            if cadastral_data:
                # Ensure all required fields exist (even if None)
                cadastral_data.setdefault('cadastralReference', None)
                cadastral_data.setdefault('municipality', None)
                cadastral_data.setdefault('province', None)
                cadastral_data.setdefault('address', None)
                cadastral_data.setdefault('coordinates', {'lon': longitude, 'lat': latitude})
                cadastral_data.setdefault('geometry', None)  # Explicitly set to None if missing
                cadastral_data['region'] = region
                
                # Cache successful response
                if _cache and _cache.is_available:
                    _cache.set_by_coordinates(latitude, longitude, cadastral_data)
                
                return jsonify(cadastral_data), 200
            else:
                # Return consistent structure even when not found (for graceful frontend degradation)
                return jsonify({
                    'cadastralReference': None,
                    'municipality': None,
                    'province': None,
                    'address': None,
                    'coordinates': {'lon': longitude, 'lat': latitude},
                    'geometry': None,
                    'region': region,
                    'error': 'Parcel not found',
                    'message': 'No cadastral parcel found at the given coordinates'
                }), 404
        
        elif region == 'euskadi':
            # Use Euskadi WFS client
            if not EuskadiCatastroClient:
                return jsonify({
                    'error': 'Service unavailable',
                    'region': region,
                    'message': 'Euskadi cadastral client not available'
                }), 503
            
            client = EuskadiCatastroClient()
            cadastral_data = client.query_by_coordinates(longitude, latitude, srs)
            
            # Ensure consistent response structure
            if cadastral_data:
                # Ensure all required fields exist (even if None)
                cadastral_data.setdefault('cadastralReference', None)
                cadastral_data.setdefault('municipality', None)
                cadastral_data.setdefault('province', None)
                cadastral_data.setdefault('address', None)
                cadastral_data.setdefault('coordinates', {'lon': longitude, 'lat': latitude})
                cadastral_data.setdefault('geometry', None)  # Explicitly set to None if missing
                cadastral_data['region'] = region
                
                # Cache successful response
                if _cache and _cache.is_available:
                    _cache.set_by_coordinates(latitude, longitude, cadastral_data)
                
                return jsonify(cadastral_data), 200
            else:
                # Return consistent structure even when not found (for graceful frontend degradation)
                return jsonify({
                    'cadastralReference': None,
                    'municipality': None,
                    'province': None,
                    'address': None,
                    'coordinates': {'lon': longitude, 'lat': latitude},
                    'geometry': None,
                    'region': region,
                    'error': 'Parcel not found',
                    'message': 'No cadastral parcel found at the given coordinates'
                }), 404
        
        else:
            return jsonify({
                'error': 'Unknown region',
                'region': region,
                'message': f'Unexpected region: {region}'
            }), 500
        
    except Exception as e:
        logger.error(f"Error in query_by_coordinates: {e}", exc_info=True)
        return jsonify({
            'error': 'Internal server error',
            'message': str(e)
        }), 500


# =============================================================================
# Building Endpoints
# =============================================================================


def _get_spanish_client():
    """Helper to instantiate Spanish State Catastro client."""
    if not SpanishStateCatastroClient:
        return None
    return SpanishStateCatastroClient()


def _get_navarra_client():
    """Helper to instantiate Navarra Catastro client."""
    if not NavarraCatastroClient:
        return None
    return NavarraCatastroClient()


def _get_buildings_for_bbox(bbox):
    """
    Internal helper: query buildings for a bbox with regional routing.

    Args:
        bbox: Tuple (minx, miny, maxx, maxy) in WGS84

    Returns:
        (data_dict, status_code) where data_dict is the response body.
    """
    centre_lat = (bbox[1] + bbox[3]) / 2.0
    centre_lon = (bbox[0] + bbox[2]) / 2.0
    region = get_region_for_bbox(bbox)

    if region == 'spain':
        client = _get_spanish_client()
        if not client:
            return {'error': 'Spanish State Catastro client not available'}, 503
        buildings = client.get_buildings(bbox)
    elif region == 'navarra':
        client = _get_navarra_client()
        if not client:
            return {'error': 'Navarra Catastro client not available'}, 503
        buildings = client.query_buildings(bbox)
    elif region == 'euskadi':
        client = EuskadiCatastroClient() if EuskadiCatastroClient else None
        if not client:
            return {'error': 'Euskadi Catastro client not available'}, 503
        buildings = client.query_buildings(bbox)
        if not buildings:
            return {'type': 'FeatureCollection', 'features': []}, 200
    else:
        return {'error': f'Unknown region: {region}'}, 500

    if not buildings:
        return {'type': 'FeatureCollection', 'features': []}, 200

    return buildings, 200


def _parcel_lookup_keys(parcel_id: str) -> tuple[list[str], list[str]]:
    """Build Orion URNs and DB lookup keys from parcel id, URN, or cadastral ref."""
    raw = (parcel_id or '').strip()
    uuid_part = raw.split(':')[-1] if raw.startswith('urn:') else raw
    orion_ids = [f'urn:ngsi-ld:AgriParcel:{uuid_part}']
    if raw.startswith('urn:'):
        orion_ids.insert(0, raw)
    all_keys = list(dict.fromkeys([raw, uuid_part, *orion_ids]))
    return orion_ids, all_keys


def _geometry_from_entity(entity: dict) -> Optional[dict]:
    """Extract GeoJSON geometry from an AgriParcel NGSI-LD entity."""
    location = entity.get('location') or entity.get('https://uri.etsi.org/ngsi-ld/location')
    if not isinstance(location, dict):
        return None
    geo_value = location.get('value') or location
    if isinstance(geo_value, dict) and geo_value.get('type'):
        return geo_value
    return None


def _get_parcel_geom_from_orion(tenant_id: str, orion_ids: list[str]) -> Optional[dict]:
    """Fallback: read parcel geometry directly from Orion-LD."""
    for urn in orion_ids:
        entity = get_entity(tenant_id, urn, entity_type='AgriParcel')
        if not entity:
            continue
        geometry = _geometry_from_entity(entity)
        if geometry:
            return geometry
    return None


def _get_parcel_geom(parcel_id):
    """
    Get parcel geometry from PostGIS read-model, with Orion-LD fallback.

    Args:
        parcel_id: AgriParcel UUID, full URN, cadastral reference, or read-model id

    Returns:
        GeoJSON geometry dict, or None if not found.
    """
    orion_ids, lookup_keys = _parcel_lookup_keys(parcel_id)
    tenant_id = getattr(g, 'tenant_id', None) or getattr(g, 'tenant', None)

    try:
        conn = psycopg2.connect(POSTGRES_URL)
        cur = conn.cursor(cursor_factory=RealDictCursor)

        where_parts = [
            "orion_entity_id = ANY(%s)",
            "cadastral_reference = ANY(%s)",
        ]
        params: list[Any] = [lookup_keys, lookup_keys]

        if str(parcel_id).isdigit():
            where_parts.append("id::text = %s")
            params.append(str(parcel_id))

        sql = f"""
            SELECT ST_AsGeoJSON(geometry) as geometry
            FROM cadastral_parcels
            WHERE ({' OR '.join(where_parts)})
        """
        if tenant_id:
            cur.execute("SELECT set_config('app.current_tenant', %s, false)", (tenant_id,))
            sql += " AND tenant_id = %s"
            params.append(tenant_id)

        sql += " LIMIT 1"
        cur.execute(sql, tuple(params))
        row = cur.fetchone()
        cur.close()
        conn.close()
        if row and row.get('geometry'):
            return json.loads(row['geometry'])
    except Exception as e:
        logger.error(f"Error getting parcel geometry for {parcel_id}: {e}")

    if tenant_id:
        return _get_parcel_geom_from_orion(tenant_id, orion_ids)
    return None


# Page size for listing a tenant's AgriParcels from Orion-LD.
_ORION_PAGE = 100


def _tenant_parcels_in_bbox(tenant_id: str, bbox: tuple) -> list:
    """Return (entity_id, shapely geometry) for the tenant's parcels in `bbox`.

    The SDK query has no geo filter, so every AgriParcel's location is read and
    filtered here; a tenant has few parcels. Broker errors propagate.
    """
    view = box(*bbox)
    client = get_orion_client(tenant_id)
    parcels = []
    offset = 0
    while True:
        page = client.query_entities(
            type='AgriParcel', attrs='location', limit=_ORION_PAGE, offset=offset,
        )
        for entity in page:
            geometry = _geometry_from_entity(entity)
            if not geometry:
                continue
            try:
                parcel_shape = shape(geometry)
            except Exception:
                logger.warning("Skipping parcel %s with invalid geometry", entity.get('id'))
                continue
            if parcel_shape.intersects(view):
                parcels.append((entity['id'], parcel_shape))
        if len(page) < _ORION_PAGE:
            break
        offset += _ORION_PAGE
    return parcels


def _parcel_buildings_cache_key(tenant_id: str, parcel_id: str, parcel_shape) -> str:
    """Cache key bound to the parcel geometry, so editing the parcel invalidates it."""
    digest = hashlib.sha256(parcel_shape.wkb).hexdigest()[:16]
    return f"{tenant_id}:{parcel_id}:{digest}"


def _buildings_in_parcel(tenant_id: str, parcel_id: str, parcel_shape) -> list:
    """Buildings intersecting one parcel, cached per parcel geometry.

    Raises RuntimeError when the regional building service fails.
    """
    key = _parcel_buildings_cache_key(tenant_id, parcel_id, parcel_shape)
    if _cache and _cache.is_available:
        cached = _cache.get_parcel_buildings(key)
        if cached is not None:
            return cached

    data, status = _get_buildings_for_bbox(parcel_shape.bounds)
    if status != 200:
        raise RuntimeError(f"building service returned {status}: {data}")

    features = []
    for feat in (data or {}).get('features', []):
        try:
            if parcel_shape.intersects(shape(feat.get('geometry', {}))):
                features.append(feat)
        except Exception:
            continue

    if _cache and _cache.is_available:
        _cache.set_parcel_buildings(key, features)
    return features


def _buildings_for_tenant_view(tenant_id: str, bbox: tuple) -> dict:
    """Buildings inside the tenant's parcels that fall in the viewport `bbox`.

    One building-service query per visible parcel instead of one for the whole
    viewport: the map shows the tenant's own buildings only, and the regional
    services' feature cap stops mattering. A failing parcel is logged and
    skipped; buildings shared by adjacent parcels are returned once.
    """
    features = []
    seen = set()
    for parcel_id, parcel_shape in _tenant_parcels_in_bbox(tenant_id, bbox):
        try:
            parcel_features = _buildings_in_parcel(tenant_id, parcel_id, parcel_shape)
        except Exception as exc:
            logger.warning("Buildings for parcel %s failed: %s", parcel_id, exc)
            continue
        for feat in parcel_features:
            fid = feat.get('id')
            dedupe_key = fid if fid is not None else json.dumps(feat.get('geometry'), sort_keys=True)
            if dedupe_key in seen:
                continue
            seen.add(dedupe_key)
            features.append(feat)
    return {'type': 'FeatureCollection', 'features': features}


@api_bp.route('/buildings', methods=['GET'])
@require_auth
def get_buildings():
    """
    Get 3D building footprints inside the tenant's parcels within a bounding box.

    Query params:
        bbox: west,south,east,north (WGS84, required)

    Returns:
        GeoJSON FeatureCollection with 'height' property, limited to buildings
        that intersect one of the tenant's parcels in the viewport.
    """
    bbox_str = request.args.get('bbox')
    parcel_id = request.args.get('parcel_id')

    if parcel_id and not bbox_str:
        return get_parcel_buildings(parcel_id)

    if not bbox_str:
        return jsonify({'error': 'bbox or parcel_id parameter required'}), 400

    try:
        parts = [float(x) for x in bbox_str.split(',')]
        if len(parts) != 4:
            return jsonify({'error': 'bbox requires exactly 4 values: west,south,east,north'}), 400
        bbox = tuple(parts)
    except (ValueError, TypeError):
        return jsonify({'error': 'Invalid bbox format. Use: west,south,east,north'}), 400

    tenant_id = getattr(g, 'tenant_id', None) or getattr(g, 'tenant', None)
    if not tenant_id:
        return jsonify({'error': 'Tenant context required'}), 401
    try:
        return jsonify(_buildings_for_tenant_view(tenant_id, bbox)), 200
    except Exception as exc:
        logger.exception("Could not list tenant parcels for buildings: %s", exc)
        return jsonify({'error': 'Could not load tenant parcels'}), 503


@api_bp.route('/parcels/<parcel_id>/buildings', methods=['GET'])
@require_auth
def get_parcel_buildings(parcel_id):
    """
    Get buildings intersecting with a specific parcel.

    Fetches the parcel geometry from PostGIS, then queries buildings
    in the parcel's bounding box and filters by spatial intersection.

    Args:
        parcel_id: Parcel UUID or cadastral reference

    Returns:
        GeoJSON FeatureCollection of intersecting buildings.
    """
    # Get parcel geometry from read-model
    parcel_geom = _get_parcel_geom(parcel_id)
    if not parcel_geom:
        return jsonify({'error': 'Parcel not found'}), 404

    parcel_shape = shape(parcel_geom)
    tenant_id = getattr(g, 'tenant_id', None) or getattr(g, 'tenant', None) or ''
    try:
        features = _buildings_in_parcel(tenant_id, parcel_id, parcel_shape)
    except RuntimeError as exc:
        logger.warning("Buildings for parcel %s failed: %s", parcel_id, exc)
        return jsonify({'error': 'Building service unavailable'}), 503

    return jsonify({'type': 'FeatureCollection', 'features': features}), 200


# Register blueprint (must be at module level — gunicorn never sees __main__)
app.register_blueprint(api_bp)

from app.sigpac_routes import sigpac_bp  # noqa: E402
from app.sigpac_subscription import start_background as _start_sigpac_subscription  # noqa: E402
app.register_blueprint(sigpac_bp)
_start_sigpac_subscription()

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, debug=True)

