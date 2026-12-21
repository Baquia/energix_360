# MÓDULO: FLOTA-CARGA | SUBMÓDULO: CONTROLADOR_PESV | CONDICIÓN: OPCIONAL | TIPO: 2
# app/blueprints/B_bp_controlador_pesv.py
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

bp_controlador_pesv = Blueprint(
    'controlador_pesv',
    __name__,
    url_prefix='/gestor_flota/pesv_bp'
)


# ==============================================================================
# MIDDLEWARE DE AUTORIZACIÓN MULTICAPA PESV (PAQUETE FLOTA-CARGA + ROL GRANULAR)
# ==============================================================================
def _es_solicitud_api_pesv():
    return (
        request.path.startswith('/gestor_flota/pesv_bp/api/')
        or request.path.startswith('/api/')
        or request.method in ('POST', 'PUT', 'DELETE')
        or request.is_json
        or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
    )


def pesv_required(f):
    """
    Valida en dos capas desacopladas de tipo_empresa:
    1. Capa Inquilino (Plug & Play): Que la empresa tenga activo el paquete SaaS
       'FLOTA-CARGA' (o submódulo compatible 'pesv'), respetando el bypass
       corporativo del Super-Tenant 901811727.
    2. Capa Rol Operativo y Permiso Granular:
       - Perfiles directos autorizados: controlador_pesv, controlador_flotacarga,
         gestor_flotacarga, controlador_transportecarga y admin_general.
       - Perfil administrador_operaciones: ÚNICAMENTE si posee habilitado el
         switch granular 'controlador_pesv' en su sesión.
       - Perfiles corporativos autorizados del Super-Tenant 901811727.
    """
    @wraps(f)
    def decorated_function(*args, **kwargs):
        perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()
        tipo_empresa = str(session.get('tipo_empresa') or '').strip().lower()
        empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()

        # 1. Validación de Paquete SaaS Plug & Play ('FLOTA-CARGA')
        if not (empresa_tiene_paquete_activo('FLOTA-CARGA') or empresa_tiene_paquete_activo('pesv')):
            msg_pkg = 'Acceso denegado: Su empresa no tiene activo el paquete FLOTA-CARGA / PESV.'
            if _es_solicitud_api_pesv():
                return jsonify({
                    'success': False,
                    'status': 'error',
                    'error': msg_pkg,
                    'message': msg_pkg
                }), 403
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
            'controlador_pesv',
            'controlador_flotacarga',
            'gestor_flotacarga',
            'controlador_transportecarga'
        }
        perfiles_directos_autorizados = {
            'controlador_pesv',
            'controlador_flotacarga',
            'gestor_flotacarga',
            'controlador_transportecarga',
            'admin_general'
        }

        autorizado = False
        if es_corporativo and perfil in perfiles_corporativos_autorizados:
            autorizado = True
        elif perfil in perfiles_directos_autorizados:
            autorizado = True
        elif perfil == 'administrador_operaciones' and admin_operaciones_tiene_controlador('controlador_pesv'):
            autorizado = True

        if not autorizado:
            msg_rol = 'Acceso denegado: Se requiere permiso de Controlador de Seguridad Vial (PESV).'
            if _es_solicitud_api_pesv():
                return jsonify({
                    'success': False,
                    'status': 'error',
                    'error': msg_rol,
                    'message': msg_rol
                }), 403
            flash(msg_rol, 'danger')
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('retorno_hub_universal'))

        return f(*args, **kwargs)
    return decorated_function


# ==============================================================================
# RUTAS DEL SUBMÓDULO CONTROLADOR PESV
# ==============================================================================
@bp_controlador_pesv.route('/', methods=['GET'])
@login_required_custom
@pesv_required
def index_pesv():
    """
    Controlador raíz del Plan Estratégico de Seguridad Vial (PESV).
    Calcula en tiempo real los indicadores de los pilares PESV de forma 100%
    desacoplada de tipo_empresa y con aislamiento multi-tenant estricto (Ley 1 y Ley 5).
    """
    llave_empresa = str(session.get('empresa_id') or session.get('nit') or '').strip()
    nit_activo = str(session.get('nit') or llave_empresa).strip()

    kpis = {
        'conductores_activos': 0,
        'alertas_documentos_cond': 0,
        'horas_conduccion_hoy': 0,
        'vehiculos_bloqueados': 0,
        'novedades_ruta': 0
    }

    cur = None
    try:
        # Refresco de snapshot InnoDB para lectura analítica en vivo (Ley 5)
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

        # 0. Sincronización en caliente de capacidades Plug & Play de la empresa (Ley 1)
        if llave_empresa:
            try:
                cur.execute(
                    "SELECT submodulos_activos FROM empresas WHERE nit = %s LIMIT 1",
                    (llave_empresa,)
                )
                row_emp = cur.fetchone()
                if row_emp is not None:
                    session['submodulos_activos'] = parsear_json_lista(row_emp.get('submodulos_activos'))

                cur.execute(
                    "SELECT modulo FROM modulos_empresas_autorizadas WHERE id_empresa = %s AND estatus = 'activo'",
                    (llave_empresa,)
                )
                mods_db = [m['modulo'] for m in cur.fetchall() if m.get('modulo')]
                if mods_db:
                    session['modulos_activos'] = mods_db
            except Exception as e_sync:
                print(f"Aviso PESV sincronizando paquetes en sesión: {e_sync}")

        # 1. PILAR COMPORTAMIENTO HUMANO Y OPERACIÓN EN RUTA (AISLAMIENTO MULTI-TENANT LEY 1)
        if llave_empresa:
            try:
                cur.execute("""
                    SELECT COUNT(*) AS total
                    FROM conductores_carga
                    WHERE id_empresa = %s AND COALESCE(estatus, '') != 'Inactivo'
                """, (llave_empresa,))
                resultado = cur.fetchone()
                kpis['conductores_activos'] = int(resultado['total'] or 0) if resultado else 0
            except Exception:
                try:
                    cur.execute(
                        "SELECT COUNT(*) AS total FROM conductores_carga WHERE id_empresa = %s",
                        (llave_empresa,)
                    )
                    resultado = cur.fetchone()
                    kpis['conductores_activos'] = int(resultado['total'] or 0) if resultado else 0
                except Exception as e_cond:
                    print(f"Aviso PESV conductores_activos: {e_cond}")

            try:
                cur.execute("""
                    SELECT COUNT(*) AS alertas
                    FROM conductores_carga
                    WHERE id_empresa = %s
                      AND (
                          (vencimiento_licencia_conduccion IS NOT NULL AND vencimiento_licencia_conduccion < CURDATE())
                          OR (
                              LOWER(TRIM(COALESCE(tipo_conductor, ''))) = 'tercero'
                              AND vencimiento_seguridad_social IS NOT NULL
                              AND vencimiento_seguridad_social < CURDATE()
                          )
                      )
                """, (llave_empresa,))
                resultado = cur.fetchone()
                kpis['alertas_documentos_cond'] = int(resultado['alertas'] or 0) if resultado else 0
            except Exception as e_doc:
                print(f"Aviso PESV alertas_documentos_cond: {e_doc}")

            try:
                cur.execute("""
                    SELECT COALESCE(
                        SUM(GREATEST(TIMESTAMPDIFF(HOUR, fecha_login, IFNULL(fecha_logout_manual, NOW())), 0)),
                        0
                    ) AS horas_hoy
                    FROM historial_sesiones_flota
                    WHERE id_empresa = %s AND DATE(fecha_login) = CURDATE()
                """, (llave_empresa,))
                resultado = cur.fetchone()
                kpis['horas_conduccion_hoy'] = int(resultado['horas_hoy'] or 0) if resultado else 0
            except Exception as e_horas:
                print(f"Aviso PESV horas_conduccion_hoy: {e_horas}")

            try:
                cur.execute("""
                    SELECT COUNT(*) AS novedades
                    FROM novedades_viales_flotacarga
                    WHERE id_empresa = %s AND DATE(fecha_hora) = CURDATE()
                """, (llave_empresa,))
                resultado = cur.fetchone()
                kpis['novedades_ruta'] = int(resultado['novedades'] or 0) if resultado else 0
            except Exception:
                try:
                    cur.execute("""
                        SELECT COUNT(*) AS novedades
                        FROM bitacora_viajes_flotacarga
                        WHERE id_empresa = %s
                          AND tipo_evento = 'NOVEDAD'
                          AND DATE(fecha_hora_inicio) = CURDATE()
                    """, (llave_empresa,))
                    resultado = cur.fetchone()
                    kpis['novedades_ruta'] = int(resultado['novedades'] or 0) if resultado else 0
                except Exception as e_nov:
                    print(f"Aviso PESV novedades_ruta: {e_nov}")

            # 2. PILAR VEHÍCULOS SEGUROS (DOCUMENTACIÓN + PREOPERACIONAL DIARIO)
            try:
                cur.execute("""
                    SELECT COUNT(DISTINCT v.id) AS vehiculos_bloqueados
                    FROM vehiculos v
                    LEFT JOIN inspeccion_preoperacional i
                      ON v.placa = i.placa_vehiculo
                      AND i.fecha_inspeccion = CURDATE()
                      AND i.id_empresa = v.id_empresa
                    WHERE v.id_empresa = %s
                      AND (
                          (v.vencimiento_soat IS NOT NULL AND v.vencimiento_soat < CURDATE())
                          OR (v.vencimiento_tecnomecanica IS NOT NULL AND v.vencimiento_tecnomecanica < CURDATE())
                          OR i.vehiculo_aprobado = 0
                      )
                """, (llave_empresa,))
                resultado = cur.fetchone()
                kpis['vehiculos_bloqueados'] = int(resultado['vehiculos_bloqueados'] or 0) if resultado else 0
            except Exception as e_veh:
                print(f"Aviso PESV vehiculos_bloqueados: {e_veh}")

    except Exception as e:
        print(f"Error consultando analítica PESV: {e}")
    finally:
        if cur:
            cur.close()

    nombre_usr = session.get('nombre', 'Usuario')

    return render_template(
        'B_controlador_pesv.html',
        nit=nit_activo,
        empresa=session.get('empresa', 'Empresa'),
        usuario=nombre_usr,
        nombre=nombre_usr,
        perfil=session.get('nombre_perfil', session.get('perfil', 'controlador_pesv')),
        submodulos_activos=session.get('submodulos_activos', []),
        modulos_activos=session.get('modulos_activos', []),
        active_module='dashboard',
        kpis=kpis,
        url_volver_herramientas='/gestor_flota/hub_herramientas/',
        url_volver_hub='/hub_administracion/dashboard'
    )


# ==============================================================================
# CABECERAS HTTP ANTI-CACHÉ TRANSACCIONAL EN RESPUESTAS DEL BLUEPRINT (LEY 5)
# ==============================================================================
@bp_controlador_pesv.after_request
def aplicar_cabeceras_anticache_pesv(response):
    """
    Garantiza cabeceras HTTP anti-caché en vistas HTML y respuestas JSON del
    Controlador PESV para reflejar indicadores de seguridad vial en tiempo real.
    """
    content_type = response.headers.get('Content-Type', '')
    if 'application/json' in content_type or 'text/html' in content_type:
        response.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        response.headers['Pragma'] = 'no-cache'
        response.headers['Expires'] = '0'
    return response