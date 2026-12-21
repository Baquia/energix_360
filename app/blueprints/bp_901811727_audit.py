# MÓDULO: WEBMASTER_BQAONE | SUBMÓDULO: AUDITORIA_SISTEMA | CONDICIÓN: OBLIGATORIO | TIPO: 1
# app/blueprints/bp_901811727_audit.py
import time
from functools import wraps
import psutil
from flask import Blueprint, request, jsonify, session, current_app
from app import mysql
from app.utils import login_required_custom

bp_audit = Blueprint('bp_901811727_audit', __name__)


def _resolver_empresa_audit(empresa_solicitada):
    """
    Garantiza aislamiento Multi-Tenant estricto (Ley 1):
    - Usuarios corporativos autorizados del Super-Tenant (901811727 - Baquía-EMS SAS)
      pueden consultar la bitácora de la empresa seleccionada en el selector.
    - Cualquier otro inquilino queda estrictamente confinado a su propio empresa_id de sesión.
    """
    session_emp = str(session.get('empresa_id') or session.get('nit') or '').strip()
    tipo_emp = str(session.get('tipo_empresa') or '').strip().lower()
    perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()

    roles_corporativos = {
        'gerente_bqa',
        'webmaster',
        'webmaster_admin',
        'webmaster_audit',
        'webmaster_baqone',
        'webmaster_soporte',
        'admin_general'
    }

    es_corporativo = (
        (session_emp == '901811727' or 'webmaster' in tipo_emp)
        and (perfil in roles_corporativos or 'webmaster' in perfil)
    )

    req_emp = str(empresa_solicitada or '').strip()
    if es_corporativo:
        return req_emp, True
    return session_emp, False


def _corporativo_audit_required(f):
    @wraps(f)
    def decorated_function(*args, **kwargs):
        session_emp = str(session.get('empresa_id') or session.get('nit') or '').strip()
        tipo_emp = str(session.get('tipo_empresa') or '').strip().lower()
        perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()

        roles_permitidos = {
            'gerente_bqa',
            'webmaster',
            'webmaster_admin',
            'webmaster_audit',
            'webmaster_baqone',
            'webmaster_soporte',
            'admin_general'
        }

        if not (
            (session_emp == '901811727' or 'webmaster' in tipo_emp)
            and (perfil in roles_permitidos or 'webmaster' in perfil)
        ):
            return jsonify({
                'success': False,
                'status': 'forbidden',
                'message': 'Acceso denegado: Se requieren privilegios de Auditoría Corporativa.'
            }), 403
        return f(*args, **kwargs)
    return decorated_function


# ==============================================================================
# AUDITORÍA DE EVENTOS (BITÁCORA EN VIVO)
# ==============================================================================

@bp_audit.route('/obtener_audit_log', methods=['POST'])
@login_required_custom
@_corporativo_audit_required
def obtener_audit_log():
    req_emp = request.form.get('empresa_id')
    if not req_emp and request.is_json:
        payload = request.get_json(silent=True) or {}
        req_emp = payload.get('empresa_id')

    empresa_id, _ = _resolver_empresa_audit(req_emp)
    if not empresa_id:
        return jsonify({'success': False, 'logs': [], 'message': 'Empresa requerida.'})

    cur = None
    try:
        # Refresco de snapshot transaccional InnoDB para lectura en tiempo real (Ley 5)
        mysql.connection.commit()
        cur = mysql.connection.cursor()

        # 1. Resolver el nombre comercial exacto de la empresa por su NIT
        cur.execute("SELECT nombre_comercial FROM empresas WHERE nit = %s LIMIT 1", (empresa_id,))
        row_emp = cur.fetchone()
        emp_nombre = ""
        if row_emp:
            emp_nombre = str(
                row_emp['nombre_comercial'] if isinstance(row_emp, dict) else row_emp[0] or ''
            ).strip()

        # 2. Búsqueda multi-tenant estricta en audit_log (por ID o nombre comercial del mismo inquilino)
        if emp_nombre:
            cur.execute("""
                SELECT fecha, modulo, usuario, accion, detalle, nivel
                FROM audit_log
                WHERE empresa_id = %s
                   OR (empresa_id IN ('0', '') AND TRIM(empresa_nombre) = %s)
                ORDER BY fecha DESC, id DESC
                LIMIT 100
            """, (empresa_id, emp_nombre))
        else:
            cur.execute("""
                SELECT fecha, modulo, usuario, accion, detalle, nivel
                FROM audit_log
                WHERE empresa_id = %s
                ORDER BY fecha DESC, id DESC
                LIMIT 100
            """, (empresa_id,))

        logs = cur.fetchall()
        data = []
        nombres_cols = ['fecha', 'modulo', 'usuario', 'accion', 'detalle', 'nivel']

        for row in logs:
            r = dict(zip(nombres_cols, row)) if isinstance(row, tuple) else row

            fecha_val = r.get('fecha')
            if hasattr(fecha_val, 'strftime'):
                fecha_str = fecha_val.strftime('%Y-%m-%d %H:%M:%S')
            elif fecha_val:
                fecha_str = str(fecha_val)
            else:
                fecha_str = 'N/A'

            data.append({
                'fecha': fecha_str,
                'modulo': r.get('modulo') or 'SISTEMA',
                'usuario': r.get('usuario') or 'Sistema',
                'accion': r.get('accion') or '',
                'detalle': r.get('detalle') or '',
                'nivel': r.get('nivel') or 'INFO'
            })

        resp = jsonify({'success': True, 'logs': data})
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp

    except Exception as e:
        print(f"Error Audit Log: {e}")
        return jsonify({'success': False, 'logs': [], 'message': str(e)}), 500
    finally:
        if cur:
            cur.close()


# ==============================================================================
# DIAGNÓSTICO DEL SISTEMA (HEALTH CHECK)
# ==============================================================================

@bp_audit.route('/api/health_check', methods=['GET'])
@login_required_custom
@_corporativo_audit_required
def health_check():
    health_data = {
        "status": "healthy",
        "database": {"status": "error", "latency_ms": 0},
        "server": {
            "cpu_percent": psutil.cpu_percent(),
            "ram_percent": psutil.virtual_memory().percent
        },
        "blueprints_activos": len(current_app.blueprints)
    }

    # Ping a BD filtrando por la empresa de sesión para medir latencia con aislamiento (Ley 1)
    empresa_sesion = str(session.get('empresa_id') or session.get('nit') or '901811727').strip()
    cur = None
    try:
        start_time = time.time()
        cur = mysql.connection.cursor()
        cur.execute("SELECT id FROM empresas WHERE nit = %s LIMIT 1", (empresa_sesion,))
        cur.fetchone()
        health_data["database"]["latency_ms"] = round((time.time() - start_time) * 1000, 2)
        health_data["database"]["status"] = "ok"
    except Exception:
        health_data["status"] = "degraded"
    finally:
        if cur:
            cur.close()

    resp = jsonify(health_data)
    resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
    return resp