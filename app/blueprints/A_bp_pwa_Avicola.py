# MÓDULO: GAS | SUBMÓDULO: A_bp_pwa_Avicola | CONDICIÓN: OBLIGATORIO | TIPO: 1
# app/blueprints/A_bp_pwa_Avicola.py
import os
from functools import wraps
import MySQLdb.cursors
from flask import (
    Blueprint,
    render_template,
    session,
    flash,
    redirect,
    url_for,
    request,
    jsonify,
    current_app,
    make_response
)

from app import mysql
from app.utils import (
    login_required_custom,
    parsear_json_lista,
    empresa_tiene_paquete_activo,
    admin_operaciones_tiene_controlador
)

gestionavicola_bp = Blueprint('gestionavicola', __name__)


# ==============================================================================
# GOBERNANZA MULTI-TENANT Y AUTORIZACIÓN PAQUETE URE-GLP / AVÍCOLA PWA (LEYES 1, 2, 3 Y 5)
# ==============================================================================
def _es_super_tenant_autorizado():
    """
    Valida si la sesión activa pertenece al Super-Tenant Corporativo
    (901811727 - Baquía-EMS SAS) con perfil corporativo o energético autorizado (Ley 1).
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
    """Verifica y cachea en current_app.config si `empresas` posee la columna `URE_GLP` (Ley 2)."""
    if 'AVICOLA_EMPRESAS_TIENE_URE_GLP' in current_app.config:
        return current_app.config['AVICOLA_EMPRESAS_TIENE_URE_GLP']
    try:
        cur.execute("SHOW COLUMNS FROM empresas LIKE 'URE_GLP'")
        existe = bool(cur.fetchone())
    except Exception:
        existe = False
    current_app.config['AVICOLA_EMPRESAS_TIENE_URE_GLP'] = existe
    return existe


def _sincronizar_y_validar_acceso_avicola_inquilino(nit_empresa):
    """
    Verifica si el inquilino `nit_empresa` tiene habilitado el servicio energético
    `URE-GLP` (GLP + Gestión Avícola + PWA Offline) o el módulo de pesaje `carga`,
    refrescando snapshot InnoDB (Ley 5) y asegurando la presencia de `'gas'` en
    `session['modulos_activos']` cuando `URE-GLP` está activo.
    """
    tiene_ure_sesion = empresa_tiene_paquete_activo('URE-GLP')
    tiene_carga_sesion = empresa_tiene_paquete_activo('carga')

    if tiene_ure_sesion:
        mods_sesion = parsear_json_lista(session.get('modulos_activos', []))
        if 'gas' not in mods_sesion:
            mods_sesion.append('gas')
        if 'URE-GLP' not in mods_sesion:
            mods_sesion.append('URE-GLP')
        session['modulos_activos'] = mods_sesion
        return True

    if tiene_carga_sesion:
        return True

    nit_str = str(nit_empresa or '').strip()
    if not nit_str:
        return False

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

        ure_bd = False
        if _empresas_tiene_columna_ure_glp(cur):
            cur.execute("SELECT URE_GLP FROM empresas WHERE nit = %s LIMIT 1", (nit_str,))
            row_emp = cur.fetchone()
            if row_emp and row_emp.get('URE_GLP') in (1, True, '1'):
                ure_bd = True

        cur.execute("""
            SELECT modulo
            FROM modulos_empresas_autorizadas
            WHERE id_empresa = %s AND estatus = 'activo'
        """, (nit_str,))
        mods_bd = [
            str(r['modulo']).strip()
            for r in (cur.fetchall() or [])
            if r.get('modulo')
        ]
        mods_up = {m.upper() for m in mods_bd}

        if ure_bd or bool(mods_up.intersection({'URE-GLP', 'URE_GLP', 'GAS', 'GLP', 'AVICOLA'})):
            for token_req in ('URE-GLP', 'gas', 'avicola'):
                if token_req not in mods_bd:
                    mods_bd.append(token_req)
            session['ure_glp'] = 1
            session['modulos_activos'] = mods_bd
            return True

        if 'CARGA' in mods_up:
            session['modulos_activos'] = mods_bd
            return True
    except Exception as e:
        print(f"Aviso validando acceso URE-GLP/Avícola en A_bp_pwa_Avicola: {e}")
    finally:
        if cur:
            cur.close()

    return False


def acceso_avicola_ure_glp_required(f):
    """
    Decorador de autorización multicapa para las vistas de Gestión Avícola integradas
    en el paquete `URE-GLP`:
      - Super-Tenant Corporativo (`901811727`).
      - Clientes con `URE-GLP` (o `carga`) activo y perfil operativo/controlador del dominio
        (`controlador_glp`, `supervisor_gas`, `controlador_gas`, `operador_glp`, `operador_gas`,
        `verificador_facturas_glp`, `operador_bascula`, `admin_general`), o `administrador_operaciones`
        con switch granular `controlador_glp` autorizado.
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

        if not _sincronizar_y_validar_acceso_avicola_inquilino(empresa_id):
            msg_pkg = "Acceso denegado: Su empresa no tiene habilitado el Servicio de Gestión Energética GLP / Avícola (URE-GLP)."
            if es_json:
                return jsonify(success=False, status='error', message=msg_pkg), 403
            flash(msg_pkg, "danger")
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('panel_principal'))

        perfiles_autorizados = {
            'controlador_glp',
            'supervisor_gas',
            'controlador_gas',
            'operador_glp',
            'operador_gas',
            'verificador_facturas_glp',
            'controlfacturas_gas',
            'validador_facturas_glp',
            'operador_bascula',
            'admin_general',
            'cliente_admin'
        }
        es_admin_op_autorizado = admin_operaciones_tiene_controlador([
            'controlador_glp',
            'supervisor_gas',
            'controlador_gas'
        ])

        if perfil not in perfiles_autorizados and not es_admin_op_autorizado:
            msg_rol = "Acceso denegado: Su perfil no cuenta con permisos para el módulo Avícola / GLP."
            if es_json:
                return jsonify(success=False, status='error', message=msg_rol), 403
            flash(msg_rol, "danger")
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('panel_principal'))

        return f(*args, **kwargs)
    return decorated_function


def _construir_contexto_plantilla_avicola():
    """Construye el contexto canónico de sesión Multi-Tenant para las plantillas Avícola / GLP."""
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
    nombre_usuario = str(session.get('nombre') or 'Operador GLP').strip()
    empresa_nombre = str(session.get('empresa') or 'Empresa').strip()
    perfil_activo = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()

    return {
        'usuario': nombre_usuario,
        'nombre': nombre_usuario,
        'empresa': empresa_nombre,
        'nit': empresa_id,
        'empresa_id': empresa_id,
        'perfil': perfil_activo,
        'modulos_activos': parsear_json_lista(session.get('modulos_activos', [])),
        'submodulos_activos': parsear_json_lista(session.get('submodulos_activos', []))
    }


# ==============================================================================
# RUTAS DE GESTIÓN AVÍCOLA Y APP SHELL PWA OFFLINE (PAQUETE URE-GLP)
# ==============================================================================
@gestionavicola_bp.route('/A_gestion_avicola_offline.html', methods=['GET'])
@login_required_custom
@acceso_avicola_ure_glp_required
def hub_avicola_offline():
    """
    Renderiza el Hub Operativo Avícola (`A_gestion_avicola_offline.html`) para clientes
    con el paquete `URE-GLP` activo, con cabeceras anti-caché en navegación autenticada (Ley 5).
    """
    ctx = _construir_contexto_plantilla_avicola()
    resp = make_response(render_template('A_gestion_avicola_offline.html', **ctx))
    resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
    resp.headers['Pragma'] = 'no-cache'
    resp.headers['Expires'] = '0'
    return resp


@gestionavicola_bp.route('/A_gestion_avicola.html', methods=['GET'])
@login_required_custom
@acceso_avicola_ure_glp_required
def panel_avicola():
    """
    Ruta compatible de Gestión Avícola integrada al paquete `URE-GLP`:
    - Si es Super-Tenant Corporativo (`901811727`) y existe `A_gestion_avicola.html` en disco,
      renderiza dicha vista corporativa.
    - Para usuarios autorizados de empresas cliente con `URE-GLP`, renderiza el Hub
      operativo `A_gestion_avicola_offline.html` confinado a su NIT.
    """
    ctx = _construir_contexto_plantilla_avicola()
    ruta_tpl_corp = os.path.join(current_app.root_path, 'templates', 'A_gestion_avicola.html')

    if _es_super_tenant_autorizado() and os.path.isfile(ruta_tpl_corp):
        plantilla = 'A_gestion_avicola.html'
    else:
        plantilla = 'A_gestion_avicola_offline.html'

    resp = make_response(render_template(plantilla, **ctx))
    resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
    resp.headers['Pragma'] = 'no-cache'
    resp.headers['Expires'] = '0'
    return resp


@gestionavicola_bp.route('/B_operador_glp_offline.html', methods=['GET'])
def glp_offline():
    """
    Excepción pública autorizada por Ley 3 para el recurso base del App Shell PWA Offline
    del Operador GLP (`sw.js`). Inyecta datos de sesión si existen o valores neutros seguros
    para pre-cacheo offline sin romper variables Jinja2.
    """
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
    nombre_usuario = str(session.get('nombre') or 'Operador GLP').strip()
    empresa_nombre = str(session.get('empresa') or 'Operación en Campo').strip()

    return render_template(
        'B_operador_glp_offline.html',
        usuario=nombre_usuario,
        nombre=nombre_usuario,
        empresa=empresa_nombre,
        nit=empresa_id,
        empresa_id=empresa_id
    )