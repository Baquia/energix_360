# MÓDULO: FLOTA-CARGA | SUBMÓDULO: HUB_HERRAMIENTAS_FLOTACARGA | CONDICIÓN: OPCIONAL | TIPO: 2
# app/blueprints/C_bp_hub_herramientas_flotacarga.py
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
    jsonify
)

from app import mysql
from app.utils import (
    login_required_custom,
    empresa_tiene_paquete_activo,
    admin_operaciones_tiene_controlador,
    parsear_json_lista
)

bp_hub_herramientas_flotacarga = Blueprint(
    'hub_herramientas_flotacarga',
    __name__,
    url_prefix='/gestor_flota/hub_herramientas'
)
bp_hub_herramientas_flota = bp_hub_herramientas_flotacarga


# ==============================================================================
# MIDDLEWARE DE AUTORIZACIÓN MULTICAPA FLOTA-CARGA (PAQUETE + ROL GRANULAR)
# ==============================================================================
def _es_solicitud_api_hub_herramientas():
    return (
        request.path.startswith('/gestor_flota/hub_herramientas/api/')
        or request.path.startswith('/api/')
        or request.method in ('POST', 'PUT', 'DELETE')
        or request.is_json
        or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
    )


def gestor_flota_required(f):
    """
    Valida en dos capas desacopladas de tipo_empresa:
    1. Capa Inquilino (Plug & Play): Que la empresa tenga activo el paquete SaaS
       'FLOTA-CARGA' (respetando el bypass corporativo de 901811727).
    2. Capa Rol Operativo y Permiso Granular:
       - Perfiles directos del paquete FLOTA-CARGA: controlador_flotacarga,
         gestor_flotacarga, controlador_transportecarga, controlador_pesv,
         controlador_mantenimiento_flota, controlador_mantenimiento_flotacarga,
         mantenimiento_flotacarga y admin_general.
       - Perfil administrador_operaciones: ÚNICAMENTE si posee habilitado al menos
         uno de los switches granulares del ecosistema de herramientas de flota
         ('controlador_flotacarga', 'controlador_mantenimiento_flota', 'controlador_pesv').
       - Perfiles corporativos autorizados del Super-Tenant 901811727.
    """
    @wraps(f)
    def decorated_function(*args, **kwargs):
        perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()
        tipo_empresa = str(session.get('tipo_empresa') or '').strip().lower()
        empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()

        # 1. Validación de Paquete SaaS Plug & Play ('FLOTA-CARGA')
        if not empresa_tiene_paquete_activo('FLOTA-CARGA'):
            msg_pkg = 'Acceso denegado: Su empresa no tiene activo el paquete FLOTA-CARGA.'
            if _es_solicitud_api_hub_herramientas():
                return jsonify(
                    success=False,
                    status='error',
                    error=msg_pkg,
                    message=msg_pkg
                ), 403
            flash(msg_pkg, 'danger')
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('panel_principal'))

        # 2. Validación de Rol Operativo o Permiso Granular de Usuario
        es_corporativo = (empresa_id == '901811727' or 'webmaster' in tipo_empresa)
        perfiles_corporativos_autorizados = {
            'gerente_bqa',
            'webmaster',
            'webmaster_admin',
            'webmaster_baqone',
            'admin_general',
            'controlador_flotacarga',
            'gestor_flotacarga',
            'controlador_transportecarga',
            'controlador_pesv',
            'controlador_mantenimiento_flota',
            'controlador_mantenimiento_flotacarga',
            'mantenimiento_flotacarga'
        }
        perfiles_directos_autorizados = {
            'controlador_flotacarga',
            'gestor_flotacarga',
            'controlador_transportecarga',
            'controlador_pesv',
            'controlador_mantenimiento_flota',
            'controlador_mantenimiento_flotacarga',
            'mantenimiento_flotacarga',
            'admin_general'
        }
        switches_flota_granulares = (
            'controlador_flotacarga',
            'controlador_mantenimiento_flota',
            'controlador_pesv'
        )

        autorizado = False
        if es_corporativo and perfil in perfiles_corporativos_autorizados:
            autorizado = True
        elif perfil in perfiles_directos_autorizados:
            autorizado = True
        elif perfil == 'administrador_operaciones' and admin_operaciones_tiene_controlador(switches_flota_granulares):
            autorizado = True

        if not autorizado:
            msg_rol = 'Acceso denegado: No cuenta con permisos para ingresar al Hub de Herramientas de Flota.'
            if _es_solicitud_api_hub_herramientas():
                return jsonify(
                    success=False,
                    status='error',
                    error=msg_rol,
                    message=msg_rol
                ), 403
            flash(msg_rol, 'danger')
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('retorno_hub_universal'))

        return f(*args, **kwargs)
    return decorated_function


hub_herramientas_flotacarga_required = gestor_flota_required


# ==============================================================================
# RUTA PRINCIPAL DEL SUB-HUB DE HERRAMIENTAS DE FLOTA
# ==============================================================================
@bp_hub_herramientas_flotacarga.route('/', methods=['GET'])
@login_required_custom
@gestor_flota_required
def hub_herramientas():
    empresa_id = session.get('empresa_id')
    nit_activo = str(session.get('nit') or empresa_id or '').strip()

    # Sincronización en caliente de paquetes y submódulos activos Plug & Play (Ley 1 + Ley 5)
    if nit_activo:
        cur = None
        try:
            mysql.connection.commit()
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            cur.execute(
                "SELECT submodulos_activos FROM empresas WHERE nit = %s LIMIT 1",
                (nit_activo,)
            )
            row = cur.fetchone()
            if row is not None:
                session['submodulos_activos'] = parsear_json_lista(row.get('submodulos_activos'))

            cur.execute(
                "SELECT modulo FROM modulos_empresas_autorizadas WHERE id_empresa = %s AND estatus = 'activo'",
                (nit_activo,)
            )
            mods_db = [m['modulo'] for m in cur.fetchall() if m.get('modulo')]
            if mods_db:
                session['modulos_activos'] = mods_db
        except Exception as e:
            print(f"Aviso sincronizando submódulos en Hub Herramientas: {e}")
        finally:
            if cur:
                cur.close()

    nombre_usuario = session.get('nombre', 'Usuario')

    return render_template(
        'C_hub_herramientas_flotacarga.html',
        nit=nit_activo,
        empresa=session.get('empresa', 'Empresa'),
        usuario=nombre_usuario,
        nombre=nombre_usuario,
        modulos_activos=session.get('modulos_activos', []),
        submodulos_activos=session.get('submodulos_activos', []),
        url_volver_controlador='/gestor_flota/dashboard',
        url_volver_hub='/hub_administracion/dashboard'
    )


# ==============================================================================
# CABECERAS HTTP ANTI-CACHÉ TRANSACCIONAL EN RESPUESTAS DEL BLUEPRINT (LEY 5)
# ==============================================================================
@bp_hub_herramientas_flotacarga.after_request
def aplicar_cabeceras_anticache_hub_herramientas(response):
    """
    Garantiza cabeceras HTTP anti-caché en vistas HTML y respuestas JSON del
    Sub-Hub de Herramientas de Flota para reflejar permisos Plug & Play en vivo.
    """
    content_type = response.headers.get('Content-Type', '')
    if 'application/json' in content_type or 'text/html' in content_type:
        response.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        response.headers['Pragma'] = 'no-cache'
        response.headers['Expires'] = '0'
    return response