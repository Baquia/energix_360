# MÓDULO: GAS | SUBMÓDULO: B_bp_supervisorgas | CONDICIÓN: OBLIGATORIO | TIPO: 1
# app/blueprints/B_bp_supervisorgas.py
from functools import wraps
import MySQLdb.cursors
from flask import (
    Blueprint,
    render_template,
    session,
    redirect,
    url_for,
    flash,
    request,
    jsonify,
    current_app,
    make_response
)

from app import mysql
from app.utils import (
    login_required_custom,
    empresa_tiene_paquete_activo,
    admin_operaciones_tiene_controlador
)

bp_supervisorgas = Blueprint('bp_supervisorgas', __name__)


# ==============================================================================
# GOBERNANZA MULTI-TENANT Y AUTORIZACIÓN MULTICAPA URE-GLP (LEYES 1, 2, 3 Y 5)
# ==============================================================================
def _es_super_tenant_autorizado():
    """
    Valida si la sesión activa pertenece al Super-Tenant Corporativo
    (901811727 - Baquía-EMS SAS) con perfil administrativo o energético autorizado.
    """
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
    tipo_emp = str(session.get('tipo_empresa') or '').strip().lower()
    perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()

    roles_corporativos = {
        'gerente_bqa',
        'webmaster',
        'webmaster_admin',
        'webmaster_baqone',
        'webmaster_gestionenergetica',
        'webmaster_energia',
        'webmaster_administrador_baquia',
        'admin_general'
    }
    return (
        (empresa_id == '901811727' or 'webmaster' in tipo_emp)
        and (perfil in roles_corporativos or 'webmaster' in perfil)
    )


def _empresas_tiene_columna_ure_glp(cur):
    """Verifica y cachea en current_app.config si `empresas` posee `URE_GLP` (Ley 2: Cero Globales)."""
    if 'SUP_GLP_EMPRESAS_TIENE_URE_GLP' in current_app.config:
        return current_app.config['SUP_GLP_EMPRESAS_TIENE_URE_GLP']
    try:
        cur.execute("SHOW COLUMNS FROM empresas LIKE 'URE_GLP'")
        existe = bool(cur.fetchone())
    except Exception:
        existe = False
    current_app.config['SUP_GLP_EMPRESAS_TIENE_URE_GLP'] = existe
    return existe


def _inquilino_tiene_ure_glp_activo(nit_empresa):
    """
    Verifica si la empresa en sesión tiene habilitado el paquete/servicio `URE-GLP`
    en memoria de sesión o en caliente en base de datos (`empresas.URE_GLP = 1`
    o `modulos_empresas_autorizadas`), refrescando snapshot InnoDB (Leyes 1 y 5).
    """
    if empresa_tiene_paquete_activo('URE-GLP'):
        return True

    nit_str = str(nit_empresa or '').strip()
    if not nit_str:
        return False

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

        if _empresas_tiene_columna_ure_glp(cur):
            cur.execute("SELECT URE_GLP FROM empresas WHERE nit = %s LIMIT 1", (nit_str,))
            row_emp = cur.fetchone()
            if row_emp and row_emp.get('URE_GLP') in (1, True, '1'):
                session['ure_glp'] = 1
                return True

        cur.execute("""
            SELECT 1
            FROM modulos_empresas_autorizadas
            WHERE id_empresa = %s
              AND estatus = 'activo'
              AND UPPER(TRIM(modulo)) IN ('URE-GLP', 'URE_GLP', 'GAS', 'GLP')
            LIMIT 1
        """, (nit_str,))
        if cur.fetchone():
            session['ure_glp'] = 1
            return True
    except Exception as e:
        print(f"Aviso verificando URE-GLP en B_bp_supervisorgas: {e}")
    finally:
        if cur:
            cur.close()

    return False


def controlador_glp_cliente_required(f):
    """
    Decorador Plug & Play para la consola del Controlador de Gestión Energética GLP del cliente:
      1. Verifica que el inquilino tenga activo el servicio `URE-GLP` (bypass para 901811727).
      2. Autoriza perfiles directos (`controlador_glp`, `supervisor_gas`, `controlador_gas`,
         `admin_general`), Super-Tenant corporativo o `administrador_operaciones` con el
         switch granular `controlador_glp` habilitado.
      3. Redirige sin bucles en caso de rechazo (403 JSON para AJAX/API o retorno seguro al Hub).
    """
    @wraps(f)
    def decorated_function(*args, **kwargs):
        es_json = bool(
            request.is_json or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
        )

        if _es_super_tenant_autorizado():
            return f(*args, **kwargs)

        empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
        perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()

        if not _inquilino_tiene_ure_glp_activo(empresa_id):
            msg_pkg = "Acceso denegado: Su empresa no tiene habilitado el Servicio de Gestión Energética GLP (URE-GLP)."
            if es_json:
                return jsonify(success=False, status='error', message=msg_pkg), 403
            flash(msg_pkg, "danger")
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('panel_principal'))

        perfiles_directos = {
            'controlador_glp',
            'supervisor_gas',
            'controlador_gas',
            'admin_general'
        }
        tiene_switch_granular = admin_operaciones_tiene_controlador([
            'controlador_glp',
            'supervisor_gas',
            'controlador_gas'
        ])

        if perfil not in perfiles_directos and not tiene_switch_granular:
            msg_rol = "Acceso denegado: No cuenta con rol de Controlador de Gestión Energética GLP ni permiso granular asignado."
            if es_json:
                return jsonify(success=False, status='error', message=msg_rol), 403
            flash(msg_rol, "danger")
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('panel_principal'))

        return f(*args, **kwargs)
    return decorated_function


# ==============================================================================
# CONSOLA DEL CONTROLADOR DE GESTIÓN ENERGÉTICA GLP (CLIENTE / HUB OPERACIONES)
# ==============================================================================
@bp_supervisorgas.route('/controlador_glp/dashboard', methods=['GET'])
@bp_supervisorgas.route('/B_controladorgas.html', methods=['GET'])
@bp_supervisorgas.route('/B_supervisorgas.html', methods=['GET'])
@login_required_custom
@controlador_glp_cliente_required
def panel_supervisor():
    """
    Renderiza la consola operativa `B_controladorgas.html` estrictamente confinada
    al NIT de la empresa en sesión, inyectando variables canónicas de encabezado y
    ruta dinámica de retorno para el Dock Flotante normativo (Ley 6).
    """
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
    empresa_nombre = str(session.get('empresa') or 'Empresa').strip()
    nombre_usuario = str(session.get('nombre') or 'Controlador GLP').strip()
    perfil_activo = str(session.get('nombre_perfil') or session.get('perfil') or 'controlador_glp').strip().lower()

    if perfil_activo == 'administrador_operaciones':
        url_volver_hub = '/hub_operaciones/dashboard'
    elif empresa_id == '901811727':
        url_volver_hub = '/hub_gerencia_baquia.html'
    else:
        url_volver_hub = '/hub_administracion/dashboard'

    html = render_template(
        'B_controladorgas.html',
        nombre=nombre_usuario,
        usuario=nombre_usuario,
        empresa=empresa_nombre,
        empresa_id=empresa_id,
        nit=empresa_id,
        perfil=perfil_activo,
        url_volver_hub=url_volver_hub
    )

    resp = make_response(html)
    resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
    resp.headers['Pragma'] = 'no-cache'
    resp.headers['Expires'] = '0'
    return resp