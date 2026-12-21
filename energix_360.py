# MÓDULO: UNIVERSAL | SUBMÓDULO: MOTOR_PRINCIPAL | CONDICIÓN: OBLIGATORIO | TIPO: 1
# energix_360.py
import os
import uuid
import json
import inspect
import re
import time
from functools import wraps
from datetime import datetime, timedelta, timezone

from flask import (
    render_template,
    request,
    redirect,
    url_for,
    flash,
    session,
    jsonify,
    send_from_directory,
    current_app
)
import MySQLdb
import MySQLdb.cursors

from app import create_app, mysql, csrf, bcrypt
from app.forms import LoginForm
from app.utils import (
    registrar_auditoria,
    registrar_operacion_ley8,
    parsear_json_lista,
    obtener_matriz_maestra_activa,
    normalizar_clave_paquete,
    obtener_categoria_paquete,
    clasificar_paquetes_por_categoria,
    obtener_columnas_ure_paquetes,
    normalizar_clave_controlador,
    resolver_descriptor_perfil_matriz,
    obtener_perfiles_multi_sesion,
    obtener_modulos_habilitados_usuario_sesion,
    admin_operaciones_tiene_controlador,
    empresa_tiene_paquete_activo
)

# ==============================================================================
# 1. CONFIGURACIÓN DE RUTAS FÍSICAS E INICIALIZACIÓN (App Factory - Ley 2)
# ==============================================================================
base_dir = os.path.abspath(os.path.dirname(__file__))
static_path = os.path.join(base_dir, "app", "static")

app = create_app()
app.static_folder = static_path
app.static_url_path = "/static"


# ==============================================================================
# HELPERS INTERNOS DE MATRIZ DINÁMICA, ESQUEMA Y GOBERNANZA CORPORATIVA (LEYES 1 Y 2)
# ==============================================================================
def _es_error_concurrencia_mysql(exc):
    """Detecta errores transitorios InnoDB 1213 (Deadlock) y 1205 (Lock wait timeout)."""
    if isinstance(exc, MySQLdb.OperationalError) and exc.args and exc.args[0] in (1213, 1205):
        return True
    texto = str(exc).lower()
    return ('1213' in texto) or ('1205' in texto) or ('deadlock' in texto) or ('lock wait timeout' in texto)


def _obtener_matriz_activa(refrescar=False):
    """
    Obtiene el catálogo activo de paquetes Plug & Play (SAAS y SERVICIO_ENERGETICO)
    exclusivamente desde current_app.config['MATRIZ_MAESTRA'] (Ley 2: Cero Globales).
    """
    return obtener_matriz_maestra_activa(refrescar=refrescar)


def _es_super_tenant_sesion():
    """Verifica si la sesión autenticada pertenece a la entidad corporativa raíz (901811727)."""
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
    tipo_emp = str(session.get('tipo_empresa') or '').strip().lower()
    return empresa_id == '901811727' or 'webmaster' in tipo_emp


def _es_admin_corporativo_sesion():
    """
    Valida pertenencia estricta al Super-Tenant Corporativo (901811727 - Baquía-EMS SAS)
    con perfil administrativo corporativo autorizado (Ley 1).
    """
    if not _es_super_tenant_sesion():
        return False

    perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()
    roles_corporativos = {
        'gerente_bqa',
        'webmaster',
        'webmaster_admin',
        'webmaster_baqone',
        'admin_general'
    }
    return (perfil in roles_corporativos) or ('webmaster' in perfil)


def _resolver_paquete_desde_clave(valor, matriz=None):
    """
    Resuelve dinámicamente una clave de módulo, alias o submódulo hacia su paquete
    canónico en MATRIZ_MAESTRA (SAAS o SERVICIO_ENERGETICO como URE-GLP).
    Retorna '' si pertenece a un servicio independiente fuera de paquetes (ej. carga/báscula).
    """
    texto = str(valor or '').strip()
    if not texto:
        return ''

    pkg_directo = normalizar_clave_paquete(texto)
    if pkg_directo:
        return pkg_directo

    catalogo = matriz if isinstance(matriz, dict) else _obtener_matriz_activa()
    val_up = texto.upper()
    val_low = texto.lower()

    if val_up in catalogo:
        return val_up

    for pkg_key, pkg_cfg in catalogo.items():
        clave_canon = str(pkg_key).strip().upper()
        aliases = [str(a).strip().lower() for a in pkg_cfg.get('aliases_paquete', []) if str(a or '').strip()]
        submods = [str(s).strip().lower() for s in pkg_cfg.get('submodulos_incluidos', []) if str(s or '').strip()]
        col_ure = str(pkg_cfg.get('columna_ure') or '').strip().lower()
        if val_low in aliases or val_low in submods or (col_ure and val_low == col_ure):
            return clave_canon

    return ''


def _resolver_paquetes_activos_empresa(modulos_lista, submodulos_lista, nit_empresa='', ure_glp_activo=False, matriz=None):
    """
    Consolida en orden canónico los paquetes activos del inquilino (SAAS y SERVICIO_ENERGETICO),
    incorporando automáticamente 'URE-GLP' cuando la empresa registra `empresas.URE_GLP = 1`.
    """
    catalogo = matriz if isinstance(matriz, dict) else _obtener_matriz_activa()
    if str(nit_empresa or '').strip() == '901811727':
        return list(catalogo.keys())

    detectados = []
    if ure_glp_activo and 'URE-GLP' in catalogo:
        detectados.append('URE-GLP')

    for item in (list(modulos_lista or []) + list(submodulos_lista or [])):
        pkg = _resolver_paquete_desde_clave(item, catalogo)
        if pkg and pkg in catalogo and pkg not in detectados:
            detectados.append(pkg)

    return [k for k in catalogo.keys() if k in detectados] + [p for p in detectados if p not in catalogo]


def _empresas_tiene_funcionalidades_operador(cur):
    """Verifica y cachea en current_app.config si `empresas` posee `funcionalidades_operador` (Ley 2)."""
    if 'BQA_EMPRESAS_TIENE_FUNC_OP' in current_app.config:
        return current_app.config['BQA_EMPRESAS_TIENE_FUNC_OP']
    try:
        cur.execute("SHOW COLUMNS FROM empresas LIKE 'funcionalidades_operador'")
        existe = bool(cur.fetchone())
    except Exception:
        existe = False
    current_app.config['BQA_EMPRESAS_TIENE_FUNC_OP'] = existe
    return existe


def _empresas_tiene_ure_glp(cur):
    """Verifica y cachea en current_app.config si `empresas` posee la columna `URE_GLP` (Ley 2)."""
    if 'BQA_EMPRESAS_TIENE_URE_GLP' in current_app.config:
        return current_app.config['BQA_EMPRESAS_TIENE_URE_GLP']
    try:
        cur.execute("SHOW COLUMNS FROM empresas LIKE 'URE_GLP'")
        existe = bool(cur.fetchone())
    except Exception:
        existe = False
    current_app.config['BQA_EMPRESAS_TIENE_URE_GLP'] = existe
    return existe


def _obtener_columnas_tabla_usuarios(cur):
    """Obtiene y cachea en current_app.config el conjunto de columnas reales de `usuarios` (Ley 2)."""
    if 'BQA_USUARIOS_COLUMNAS_SET' in current_app.config:
        return current_app.config['BQA_USUARIOS_COLUMNAS_SET']
    cols = set()
    try:
        cur.execute("SHOW COLUMNS FROM usuarios")
        for r in (cur.fetchall() or []):
            nom = r['Field'] if isinstance(r, dict) else r[0]
            if nom:
                cols.add(str(nom).strip().lower())
    except Exception:
        cols = {'id', 'cedula', 'nombre', 'password', 'perfil', 'id_perfil', 'empresa_id', 'empresa'}
    current_app.config['BQA_USUARIOS_COLUMNAS_SET'] = cols
    return cols


def _interpretar_bandera_booleana(valor, defecto=False):
    if valor is None or str(valor).strip() == '':
        return defecto
    if isinstance(valor, bool):
        return valor
    if isinstance(valor, (int, float)):
        return bool(valor)
    return str(valor).strip().lower() in ('1', 'true', 'si', 'sí', 'yes', 'on', 'activo')


def _normalizar_plantilla_legada_glp(archivo_destino):
    """Sanea referencias heredadas a `B_supervisorgas.html` hacia la plantilla real `B_controladorgas.html`."""
    arch = str(archivo_destino or '').strip()
    if arch.lower() == 'b_supervisorgas.html':
        return 'B_controladorgas.html'
    return arch


# ==============================================================================
# 2. AUDITORÍA TRANSACCIONAL CENTRALIZADA BQA-ONE (ESQUEMA ESTRICTO LEY 8)
# ==============================================================================
def registrar_operacion_bqa(
    cur,
    accion,
    datos,
    empresa_override=None,
    empresa_id_override=None,
    usuario_override=None,
    cedula_override=None
):
    """
    Registra atómicamente en `registro_operaciones_bqa_one` dentro de la misma
    transacción activa del cursor `cur`, cumpliendo estrictamente el esquema de la Ley 8.
    """
    registrar_operacion_ley8(
        cur=cur,
        accion=accion,
        datos=datos,
        backend_emisor='energix_360.py',
        backend='energix_360',
        empresa_override=empresa_override,
        empresa_id_override=empresa_id_override,
        usuario_override=usuario_override,
        cedula_override=cedula_override
    )


# ==============================================================================
# 3. MIDDLEWARE Y DECORADORES DE SEGURIDAD (GOBERNANZA DE SESIÓN Y PLUG & PLAY)
# ==============================================================================
@app.after_request
def add_security_headers(response):
    content_type = response.headers.get("Content-Type", "")
    if "text/html" in content_type or request.path.startswith("/api/"):
        response.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
        response.headers["Pragma"] = "no-cache"
        response.headers["Expires"] = "0"
    return response


def login_required_custom(f):
    @wraps(f)
    def decorated_function(*args, **kwargs):
        es_peticion_json = bool(
            request.is_json or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
        )

        if 'usuario_id' not in session:
            if es_peticion_json:
                return jsonify(success=False, message="Sesión expirada o no autenticada."), 401
            flash('Debe iniciar sesión para acceder a esta página.', 'warning')
            return redirect(url_for('index'))

        # --- LÓGICA DE CADUCIDAD DIARIA (4:00 A.M. HORA COLOMBIA UTC-5) ---
        ahora_utc = datetime.now(timezone.utc)
        ahora_colombia = ahora_utc - timedelta(hours=5)
        corte_hoy = ahora_colombia.replace(hour=4, minute=0, second=0, microsecond=0)

        if ahora_colombia >= corte_hoy:
            limite_corte_timestamp = corte_hoy.timestamp()
        else:
            limite_corte_timestamp = (corte_hoy - timedelta(days=1)).timestamp()

        login_time = session.get('login_time')

        if not login_time or login_time < limite_corte_timestamp:
            session.clear()
            if es_peticion_json:
                return jsonify(success=False, message="Sesión expirada por cambio de turno (4:00 a.m.)."), 401
            flash('Tu sesión ha expirado por cambio de turno (4:00 a.m.). Por favor, ingresa nuevamente.', 'warning')
            return redirect(url_for('index'))

        # --- LÓGICA DE CONTROL DE SESIONES ÚNICAS POR DISPOSITIVO (DINÁMICA CON MATRIZ_MAESTRA) ---
        perfil = str(session.get('nombre_perfil', session.get('perfil', ''))).strip().lower()
        perfiles_multi_sesion = obtener_perfiles_multi_sesion()

        if perfil not in perfiles_multi_sesion:
            token_sesion_actual = session.get('token_sesion')
            usuario_id = session.get('usuario_id')
            empresa_id = session.get('empresa_id')

            if token_sesion_actual and usuario_id and empresa_id:
                cur = None
                try:
                    cur = mysql.connection.cursor()
                    cur.execute(
                        "SELECT token_sesion FROM usuarios WHERE id = %s AND empresa_id = %s",
                        (usuario_id, empresa_id)
                    )
                    row = cur.fetchone()
                    token_bd = row.get('token_sesion') if isinstance(row, dict) else (row[0] if row else None)
                    if row and token_bd != token_sesion_actual:
                        session.clear()
                        if es_peticion_json:
                            return jsonify(success=False, message="Sesión cerrada por ingreso en otro dispositivo."), 401
                        flash('Tu sesión fue cerrada porque ingresaste desde otro dispositivo.', 'danger')
                        return redirect(url_for('index'))
                except Exception as e:
                    print(f"Error validando token de sesión única: {e}")
                finally:
                    if cur:
                        cur.close()

        return f(*args, **kwargs)
    return decorated_function


def submodulo_required(submodulo_nombre):
    """
    Middleware Plug & Play: Verifica si el inquilino tiene habilitado el paquete
    (SAAS o SERVICIO_ENERGETICO) o submódulo en su sesión (respetando el bypass corporativo de 901811727).
    """
    def decorator(f):
        @wraps(f)
        def decorated_function(*args, **kwargs):
            if not empresa_tiene_paquete_activo(submodulo_nombre):
                if request.is_json or request.headers.get('X-Requested-With') == 'XMLHttpRequest':
                    return jsonify(
                        success=False,
                        message=f"Acceso denegado: Su empresa no tiene activo el submódulo {submodulo_nombre}."
                    ), 403
                flash(f'Acceso denegado: Su empresa no tiene activo el submódulo de {submodulo_nombre}.', 'danger')
                return redirect(url_for('panel_principal'))
            return f(*args, **kwargs)
        return decorated_function
    return decorator


# ==============================================================================
# 4. RUTAS OFFLINE (PWA) Y RETORNO UNIVERSAL DE HUBS (SAAS + GESTIÓN ENERGÉTICA)
# ==============================================================================
@app.route("/login_energix360_offline.html")
def login_energix360_offline():
    return render_template("login_energix360_offline.html")


@app.route("/sw.js")
def sw():
    return send_from_directory(app.static_folder, "sw.js", mimetype="application/javascript")


def _resolver_destino_corporativo_901811727(nombre_perfil):
    """Resuelve el Super-Hub corporativo de Baquía-EMS SAS (901811727) exclusivamente por perfil."""
    if nombre_perfil in ('gerente_bqa', 'webmaster', 'webmaster_admin', 'admin_general'):
        return '/hub_gerencia_baquia.html'
    if nombre_perfil == 'webmaster_baqone':
        return '/hub_webmaster_baqone.html'
    if nombre_perfil in ('webmaster_gestionenergetica', 'webmaster_energia'):
        return '/hub_gestion_energetica.html'
    if nombre_perfil in ('webmaster_controlador_mantenimiento', 'controlador_mantenimiento'):
        return '/B_controlador_mantenimiento.html'
    if nombre_perfil == 'operador_mantenimiento':
        return '/B_operador_mantenimiento.html'
    if nombre_perfil == 'webmaster_administrador_baquia':
        return '/hub_administracion_baquia.html'
    return '/hub_gerencia_baquia.html'


@app.route('/hub_administracion/dashboard')
@login_required_custom
def retorno_hub_universal():
    """
    Enlace universal de retorno para el botón normativo '⬅ Volver al Hub':
    - Super-Tenant 901811727: retorna al Super-Hub corporativo según perfil.
    - 'administrador_operaciones': retorna siempre a /hub_operaciones/dashboard.
    - Controladores directos (FLOTA-CARGA, WMS, MANTENIMIENTO, URE-GLP o nuevos paquetes):
      retorna a su consola raíz activa sin bucles de redirección.
    """
    nombre_perfil = str(session.get('nombre_perfil', session.get('perfil', ''))).strip().lower()
    empresa_id = str(session.get('empresa_id', '')).strip()

    if empresa_id == '901811727':
        return redirect(_resolver_destino_corporativo_901811727(nombre_perfil))

    if nombre_perfil == 'administrador_operaciones':
        return redirect('/hub_operaciones/dashboard')

    if nombre_perfil in ('gestor_flotacarga', 'controlador_flotacarga', 'controlador_transportecarga'):
        if empresa_tiene_paquete_activo('FLOTA-CARGA'):
            return redirect('/gestor_flota/dashboard')

    if nombre_perfil in ('controlador_bodegas', 'controlador_logistica'):
        if empresa_tiene_paquete_activo('WMS') and 'bodegas.control_logistica' in current_app.view_functions:
            return redirect(url_for('bodegas.control_logistica'))

    if nombre_perfil == 'controlador_mantenimiento':
        if empresa_tiene_paquete_activo('MANTENIMIENTO'):
            return redirect('/B_controlador_mantenimiento.html')

    if nombre_perfil in ('controlador_glp', 'supervisor_gas', 'controlador_gas'):
        if empresa_tiene_paquete_activo('URE-GLP'):
            return redirect('/controlador_glp/dashboard')

    descriptor = resolver_descriptor_perfil_matriz(nombre_perfil)
    if descriptor and descriptor.get('rol_base') == 'controlador':
        paquete_req = descriptor.get('paquete')
        if not paquete_req or empresa_tiene_paquete_activo(paquete_req):
            endpoint_dir = str(descriptor.get('endpoint_directo') or '').strip()
            ruta_dir = str(descriptor.get('ruta_directa') or '').strip()
            if endpoint_dir and endpoint_dir in current_app.view_functions:
                return redirect(url_for(endpoint_dir))
            if ruta_dir and ruta_dir != '/hub_administracion/dashboard':
                return redirect(ruta_dir)

    return redirect(url_for('panel_principal'))


app.add_url_rule(
    '/hub_administracion/dashboard',
    endpoint='hub_administracion.dashboard',
    view_func=retorno_hub_universal
)
app.add_url_rule(
    '/hub_administracion/dashboard',
    endpoint='bp_hub_administracion.dashboard',
    view_func=retorno_hub_universal
)


# ==============================================================================
# 5. CONTROLADOR DE INICIO (INDEX - EXCEPCIÓN PÚBLICA DE LOGIN INICIAL)
# ==============================================================================
@app.route('/')
def index():
    if 'usuario_id' in session:
        return redirect(url_for('panel_principal'))

    form = LoginForm()
    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("SELECT nit, nombre_comercial FROM empresas ORDER BY nombre_comercial ASC")
        empresas_db = cur.fetchall() or []
        form.empresa.choices = [(e['nit'], e['nombre_comercial']) for e in empresas_db]
    except Exception as err:
        print(f"Error al cargar lista de empresas: {err}")
        form.empresa.choices = []
    finally:
        if cur:
            cur.close()

    return render_template('login_energix360.html', form=form)


# ==============================================================================
# 6. PANEL DE CONTROL UNIFICADO (SAAS + SERVICIO GESTIÓN ENERGÉTICA URE-GLP)
# ==============================================================================
def _resolver_ruta_directa_operador_controlador(perfil_canon, archivo_destino):
    """
    Resuelve el acceso directo (sin tarjetas intermedias) para perfiles
    CONTROLADOR_*, OPERADOR_* y VERIFICADOR_* según los paquetes activos de la
    empresa en MATRIZ_MAESTRA (tanto SAAS como SERVICIO_ENERGETICO URE-GLP).
    """
    archivo_norm = _normalizar_plantilla_legada_glp(archivo_destino)

    # --- PAQUETE SAAS: FLOTA-CARGA ---
    if perfil_canon in ('controlador_flotacarga', 'gestor_flotacarga', 'controlador_transportecarga'):
        if empresa_tiene_paquete_activo('FLOTA-CARGA'):
            return ('redirect', '/gestor_flota/dashboard')
        return ('bloqueado', 'FLOTA-CARGA')

    if perfil_canon in ('controlador_mantenimiento_flota', 'controlador_mantenimiento_flotacarga'):
        if empresa_tiene_paquete_activo('FLOTA-CARGA'):
            return ('redirect', '/mantenimiento_flota/dashboard')
        return ('bloqueado', 'FLOTA-CARGA')

    if perfil_canon == 'controlador_pesv':
        if empresa_tiene_paquete_activo('FLOTA-CARGA'):
            if 'controlador_pesv.index_pesv' in current_app.view_functions:
                return ('redirect', url_for('controlador_pesv.index_pesv'))
            return ('redirect', '/gestor_flota/pesv_bp/')
        return ('bloqueado', 'FLOTA-CARGA')

    if perfil_canon == 'operador_flotacarga':
        if empresa_tiene_paquete_activo('FLOTA-CARGA'):
            return ('template', 'B_modulo_operador_flotacarga.html')
        return ('bloqueado', 'FLOTA-CARGA')

    # --- PAQUETE SAAS: WMS ---
    if perfil_canon in ('controlador_bodegas', 'controlador_logistica'):
        if empresa_tiene_paquete_activo('WMS'):
            if 'bodegas.control_logistica' in current_app.view_functions:
                return ('redirect', url_for('bodegas.control_logistica'))
            return ('redirect', '/B_modulo_controlador_bodegas.html')
        return ('bloqueado', 'WMS')

    if perfil_canon in ('operador_bodegas', 'operador_logistica'):
        if empresa_tiene_paquete_activo('WMS'):
            if 'oper_bodegas.bodega_operativa' in current_app.view_functions:
                return ('redirect', url_for('oper_bodegas.bodega_operativa'))
            return ('redirect', '/B_modulo_operador_bodegas.html')
        return ('bloqueado', 'WMS')

    if perfil_canon in ('verificador_bodegas', 'verificador_logistica'):
        if empresa_tiene_paquete_activo('WMS'):
            if 'verificador_bodegas.bodega_verificador' in current_app.view_functions:
                return ('redirect', url_for('verificador_bodegas.bodega_verificador'))
            return ('redirect', '/B_verificador_bodegas.html')
        return ('bloqueado', 'WMS')

    # --- PAQUETE SAAS: MANTENIMIENTO ---
    if perfil_canon in ('controlador_mantenimiento', 'webmaster_controlador_mantenimiento'):
        if empresa_tiene_paquete_activo('MANTENIMIENTO'):
            return ('redirect', '/B_controlador_mantenimiento.html')
        return ('bloqueado', 'MANTENIMIENTO')

    if perfil_canon == 'operador_mantenimiento':
        if empresa_tiene_paquete_activo('MANTENIMIENTO'):
            return ('redirect', '/B_operador_mantenimiento.html')
        return ('bloqueado', 'MANTENIMIENTO')

    # --- SERVICIO DE GESTIÓN ENERGÉTICA BAQUÍA-EMS: PAQUETE URE-GLP ---
    if perfil_canon in ('controlador_glp', 'supervisor_gas', 'controlador_gas'):
        if empresa_tiene_paquete_activo('URE-GLP'):
            return ('redirect', '/controlador_glp/dashboard')
        return ('bloqueado', 'URE-GLP')

    if perfil_canon in ('operador_glp', 'operador_gas'):
        if empresa_tiene_paquete_activo('URE-GLP'):
            if archivo_norm == 'A_gestion_avicola_offline.html':
                return ('template', 'A_gestion_avicola_offline.html')
            return ('template', 'B_operador_glp.html')
        return ('bloqueado', 'URE-GLP')

    if perfil_canon in ('verificador_facturas_glp', 'controlfacturas_gas', 'validador_facturas_glp'):
        if empresa_tiene_paquete_activo('URE-GLP'):
            if 'bp_glp.ver_facturas_glp' in current_app.view_functions:
                return ('redirect', url_for('bp_glp.ver_facturas_glp'))
            return ('redirect', '/glp/facturas')
        return ('bloqueado', 'URE-GLP')

    # --- SERVICIO INDEPENDIENTE: BÁSCULA / PESAJE CARGA AVÍCOLA ---
    if perfil_canon == 'operador_bascula' and 'bp_gestion_carga.panel_bascula' in current_app.view_functions:
        return ('redirect', url_for('bp_gestion_carga.panel_bascula'))

    # --- RESOLUCIÓN DINÁMICA PARA CUALQUIER NUEVO PAQUETE EN MATRIZ_MAESTRA ---
    descriptor = resolver_descriptor_perfil_matriz(perfil_canon)
    if descriptor is not None:
        pkg_req = str(descriptor.get('paquete') or '').strip().upper()
        if pkg_req and not empresa_tiene_paquete_activo(pkg_req):
            return ('bloqueado', pkg_req)

        accion_enr = str(descriptor.get('accion_enrutamiento') or 'auto').strip().lower()
        endpoint_dir = str(descriptor.get('endpoint_directo') or '').strip()
        ruta_dir = str(descriptor.get('ruta_directa') or '').strip()
        arch_pf = _normalizar_plantilla_legada_glp(descriptor.get('archivo') or archivo_norm)

        if accion_enr == 'template' and arch_pf:
            return ('template', arch_pf)
        if endpoint_dir and endpoint_dir in current_app.view_functions:
            return ('redirect', url_for(endpoint_dir))
        if ruta_dir:
            return ('redirect', ruta_dir)
        if arch_pf:
            mapa_sistema = ejecutar_escaneo_introspeccion()
            if arch_pf in mapa_sistema:
                return ('redirect', url_for(mapa_sistema[arch_pf]))
            return ('template', arch_pf)

    return None


@app.route('/panel_principal.html')
@login_required_custom
def panel_principal():
    nombre_perfil = str(session.get('nombre_perfil', session.get('perfil', ''))).strip().lower()
    empresa_id = str(session.get('empresa_id', '')).strip()

    # 1. BIFURCACIÓN ESTRICTA CORPORATIVA BAQUÍA-EMS SAS (NIT 901811727)
    if empresa_id == '901811727':
        return redirect(_resolver_destino_corporativo_901811727(nombre_perfil))

    # 2. ROL ADMINISTRADOR_OPERACIONES -> HUB DE OPERACIONES MULTI-PAQUETE (TARJETAS GRANULARES)
    if nombre_perfil == 'administrador_operaciones':
        return redirect('/hub_operaciones/dashboard')

    # 3. ACCESO DIRECTO (SIN TARJETAS INTERMEDIAS) PARA CONTROLADORES Y OPERADORES
    archivo_destino = _normalizar_plantilla_legada_glp(
        session.get('archivo_destino') or 'A_dashboard_universal.html'
    )
    resolucion_directa = _resolver_ruta_directa_operador_controlador(nombre_perfil, archivo_destino)

    if resolucion_directa is not None:
        accion_dir, destino_dir = resolucion_directa
        if accion_dir == 'bloqueado':
            flash(f'Acceso denegado: Su empresa no tiene activo el paquete {destino_dir} para su perfil.', 'danger')
            return render_template(
                'A_dashboard_universal.html',
                empresa=session.get('empresa', 'Empresa'),
                usuario=session.get('nombre', 'Usuario'),
                nombre=session.get('nombre', 'Usuario'),
                nit=empresa_id,
                modulos_activos=session.get('modulos_activos', []),
                submodulos_activos=session.get('submodulos_activos', []),
                perfil=nombre_perfil
            )
        if accion_dir == 'redirect':
            return redirect(destino_dir)
        if accion_dir == 'template':
            ruta_tpl_dir = os.path.join(current_app.root_path, 'templates', destino_dir)
            if not os.path.isfile(ruta_tpl_dir):
                destino_dir = 'A_dashboard_universal.html'
            return render_template(
                destino_dir,
                empresa=session.get('empresa', 'Empresa'),
                usuario=session.get('nombre', 'Usuario'),
                nombre=session.get('nombre', 'Usuario'),
                nit=empresa_id,
                modulos_activos=session.get('modulos_activos', []),
                submodulos_activos=session.get('submodulos_activos', []),
                perfil=nombre_perfil
            )

    # 4. ENRUTAMIENTO DINÁMICO ANTI-LOOP POR ARCHIVO DESTINO / INTROSPECCIÓN
    if not archivo_destino or archivo_destino == 'panel_principal.html':
        if nombre_perfil == 'admin_general' and empresa_tiene_paquete_activo('URE-GLP') and not session.get('es_cliente_saas'):
            return redirect('/controlador_glp/dashboard')
        archivo_destino = 'A_dashboard_universal.html'

    mapa_sistema = ejecutar_escaneo_introspeccion()

    if archivo_destino in mapa_sistema:
        return redirect(url_for(mapa_sistema[archivo_destino]))
    elif not archivo_destino.endswith((".html", ".htm")):
        if archivo_destino in current_app.view_functions and archivo_destino != 'panel_principal':
            return redirect(url_for(archivo_destino))
        archivo_destino = 'A_dashboard_universal.html'

    ruta_plantilla = os.path.join(current_app.root_path, 'templates', archivo_destino)
    if not os.path.isfile(ruta_plantilla):
        archivo_destino = 'A_dashboard_universal.html'

    return render_template(
        archivo_destino,
        empresa=session.get('empresa', 'Empresa'),
        usuario=session.get('nombre', 'Usuario'),
        nombre=session.get('nombre', 'Usuario'),
        nit=empresa_id,
        modulos_activos=session.get('modulos_activos', []),
        submodulos_activos=session.get('submodulos_activos', []),
        perfil=nombre_perfil
    )


# ==============================================================================
# 7. PROCESADOR DE AUTENTICACIÓN (/login VÍA JSON + HIDRATACIÓN SAAS & URE-GLP)
# ==============================================================================
@app.route('/login', methods=['GET', 'POST'])
def login():
    if request.method == 'GET':
        return redirect(url_for('index'))

    data = request.get_json(force=True, silent=True) or {}
    cedula = str(data.get('cedula') or '').strip()
    password = data.get('password')
    nombre_empresa = str(data.get('empresa') or '').strip()

    if not all([cedula, password, nombre_empresa]):
        return jsonify(success=False, message="Por favor, complete todos los campos.")

    mysql.connection.commit()
    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        tiene_func_op = _empresas_tiene_funcionalidades_operador(cur)
        tiene_ure_glp = _empresas_tiene_ure_glp(cur)

        columnas_emp = ["nit", "submodulos_activos"]
        if tiene_func_op:
            columnas_emp.append("funcionalidades_operador")
        if tiene_ure_glp:
            columnas_emp.append("URE_GLP")

        cur.execute(
            f"SELECT {', '.join(columnas_emp)} FROM empresas WHERE nombre_comercial = %s LIMIT 1",
            (nombre_empresa,)
        )
        emp_info = cur.fetchone()
        if not emp_info:
            return jsonify(success=False, message="Empresa no encontrada.")

        nit_empresa = str(emp_info['nit']).strip()
        tipo_empresa_neutro = 'webmaster' if nit_empresa == '901811727' else 'general'
        submodulos_activos_empresa = parsear_json_lista(emp_info.get('submodulos_activos'))
        funcionalidades_operador = (
            parsear_json_lista(emp_info.get('funcionalidades_operador'))
            if tiene_func_op
            else []
        )
        ure_glp_bd = bool(tiene_ure_glp and emp_info.get('URE_GLP') in (1, True, '1'))

        # JOIN con tabla perfiles aplicando aislamiento Multi-Tenant estricto (Ley 1)
        cur.execute("""
            SELECT u.*,
                   p.perfil AS nombre_perfil,
                   p.archivo_destino,
                   p.tipo_modulo,
                   p.rol_base,
                   p.paquete
            FROM usuarios u
            LEFT JOIN perfiles p
              ON (u.id_perfil = p.id OR (u.id_perfil IS NULL AND u.perfil = p.perfil AND u.empresa_id = p.nit))
             AND p.nit = u.empresa_id
            WHERE u.cedula = %s AND u.empresa_id = %s
            LIMIT 1
        """, (cedula, nit_empresa))
        usuario = cur.fetchone()

        if not usuario or not bcrypt.check_password_hash(usuario['password'], password):
            return jsonify(success=False, message="Cédula o contraseña incorrecta.")

        if str(usuario['empresa_id']).strip() != nit_empresa:
            return jsonify(success=False, message="El usuario no pertenece a la empresa seleccionada.")

        # --- GENERACIÓN DE TOKEN DE SESIÓN Y TIMESTAMP (FOR UPDATE + RETRY LEY 5 + AUDITORÍA LEY 8) ---
        token_sesion = str(uuid.uuid4())
        ahora_utc = datetime.now(timezone.utc)
        ahora_colombia = ahora_utc - timedelta(hours=5)
        login_timestamp = ahora_colombia.timestamp()

        for intento in range(3):
            try:
                cur.execute(
                    "SELECT id FROM usuarios WHERE id = %s AND empresa_id = %s FOR UPDATE",
                    (usuario['id'], nit_empresa)
                )
                cur.execute(
                    "UPDATE usuarios SET token_sesion = %s WHERE id = %s AND empresa_id = %s",
                    (token_sesion, usuario['id'], nit_empresa)
                )
                registrar_operacion_bqa(
                    cur,
                    'LOGIN_ACTUALIZAR_TOKEN_SESION',
                    {'usuario_id': usuario['id'], 'perfil': usuario.get('perfil')},
                    empresa_override=nombre_empresa,
                    empresa_id_override=nit_empresa,
                    usuario_override=usuario.get('nombre'),
                    cedula_override=usuario.get('cedula')
                )
                mysql.connection.commit()
                break
            except Exception as e:
                mysql.connection.rollback()
                if _es_error_concurrencia_mysql(e) and intento < 2:
                    time.sleep(0.25 * (intento + 1))
                    continue
                print(f"Error al guardar token de sesión: {e}")
                break

        modulos_activos = []
        try:
            cur.execute("""
                SELECT modulo FROM modulos_empresas_autorizadas
                WHERE id_empresa = %s AND estatus = 'activo'
            """, (nit_empresa,))
            modulos_activos = [m['modulo'] for m in (cur.fetchall() or []) if m.get('modulo')]
        except Exception as e:
            print(f"Error cargando módulos autorizados: {e}")
    finally:
        cur.close()

    perfil_final = str(usuario.get('nombre_perfil') or usuario.get('perfil') or '').strip().lower()
    if perfil_final == 'operador_logistica':
        perfil_final = 'operador_bodegas'

    descriptor_matriz = resolver_descriptor_perfil_matriz(perfil_final)

    archivo_destino_final = _normalizar_plantilla_legada_glp(
        usuario.get('archivo_destino')
        or (descriptor_matriz.get('archivo') if descriptor_matriz else '')
        or 'A_dashboard_universal.html'
    )
    if perfil_final == 'administrador_operaciones':
        archivo_destino_final = 'B_hub_operaciones.html'

    tipo_modulo_final = str(
        usuario.get('tipo_modulo')
        or (descriptor_matriz.get('tipo_modulo') if descriptor_matriz else '')
        or 'operativo'
    ).strip().lower()

    rol_base_final = str(
        usuario.get('rol_base')
        or (descriptor_matriz.get('rol_base') if descriptor_matriz else '')
        or 'operador'
    ).strip().lower()

    paquete_perfil_final = (
        usuario.get('paquete')
        or (descriptor_matriz.get('paquete') if descriptor_matriz else None)
    )

    modulos_usr_raw = parsear_json_lista(usuario.get('modulos_habilitados_usuario'))
    modulos_usr_norm = []
    for m_item in modulos_usr_raw:
        c_item = normalizar_clave_controlador(m_item)
        if c_item and c_item not in modulos_usr_norm:
            modulos_usr_norm.append(c_item)

    matriz_activa = _obtener_matriz_activa()
    paquetes_activos_empresa = _resolver_paquetes_activos_empresa(
        modulos_activos,
        submodulos_activos_empresa,
        nit_empresa=nit_empresa,
        ure_glp_activo=ure_glp_bd,
        matriz=matriz_activa
    )

    # Garantizar coherencia de capacidades en sesión cuando URE-GLP está activo (por paquete o por URE_GLP=1)
    es_ure_glp_activo = bool(ure_glp_bd or 'URE-GLP' in paquetes_activos_empresa or nit_empresa == '901811727')
    if es_ure_glp_activo:
        for token_glp in ('URE-GLP', 'gas', 'avicola'):
            if token_glp not in modulos_activos:
                modulos_activos.append(token_glp)
            if token_glp not in submodulos_activos_empresa:
                submodulos_activos_empresa.append(token_glp)

    clasificados_login = clasificar_paquetes_por_categoria(paquetes_activos_empresa, matriz=matriz_activa)

    session.clear()
    session.update({
        'usuario_id': usuario['id'],
        'id_perfil': usuario.get('id_perfil'),
        'nombre_perfil': perfil_final,
        'perfil': perfil_final,
        'tipo_modulo': tipo_modulo_final,
        'rol_base': rol_base_final,
        'paquete_perfil': paquete_perfil_final,
        'modulos_habilitados_usuario': modulos_usr_norm,
        'paquetes_activos': paquetes_activos_empresa,
        'ure_glp': 1 if es_ure_glp_activo else 0,
        'es_cliente_saas': bool(clasificados_login['saas']),
        'es_cliente_energetico': bool(clasificados_login['energeticos'] or es_ure_glp_activo),
        'empresa_id': nit_empresa,
        'nit': nit_empresa,
        'tipo_empresa': tipo_empresa_neutro,
        'modulos_activos': modulos_activos,
        'submodulos_activos': submodulos_activos_empresa,
        'funcionalidades_operador': funcionalidades_operador,
        'archivo_destino': archivo_destino_final,
        'nombre': usuario['nombre'],
        'empresa': nombre_empresa,
        'cedula': usuario['cedula'],
        'token_sesion': token_sesion,
        'login_time': login_timestamp
    })

    print(
        f"[{datetime.now()}] Login Exitoso - CC: {session['cedula']} | "
        f"NIT: {session['empresa_id']} | Perfil: {session['nombre_perfil']} | "
        f"Paquetes: {paquetes_activos_empresa} | Destino: {session['archivo_destino']}"
    )

    return jsonify(
        success=True,
        html="panel_principal.html",
        usuario={
            "id": usuario["id"],
            "nombre": usuario["nombre"],
            "cedula": usuario["cedula"],
            "empresa": nombre_empresa,
            "empresa_id": nit_empresa,
            "perfil": perfil_final
        }
    )


# ==============================================================================
# 8. ENRUTADOR MAESTRO UNIVERSAL (DINÁMICO POR PAQUETES SAAS Y URE-GLP)
# ==============================================================================
def ejecutar_escaneo_introspeccion(forzar_refresco=False):
    """
    Autodescubre y cachea en current_app.config['MAPA_RUTAS_AUTODESCUBIERTO'] (Ley 2)
    los endpoints GET sin parámetros obligatorios asociados a cada plantilla HTML,
    invalidándose automáticamente si cambia el registro de view_functions.
    """
    firma_endpoints = tuple(sorted(current_app.view_functions.keys()))
    if (
        not forzar_refresco
        and 'MAPA_RUTAS_AUTODESCUBIERTO' in current_app.config
        and current_app.config.get('BQA_FIRMA_VIEW_FUNCTIONS') == firma_endpoints
    ):
        return current_app.config['MAPA_RUTAS_AUTODESCUBIERTO']

    endpoints_excluidos = {
        'router_universal',
        'panel_principal',
        'retorno_hub_universal',
        'hub_administracion.dashboard',
        'bp_hub_administracion.dashboard',
        'index',
        'login',
        'logout',
        'login_energix360_offline',
        'gestionavicola.glp_offline'
    }

    endpoints_get_sin_args = set()
    for rule in current_app.url_map.iter_rules():
        if 'GET' in (rule.methods or set()) and len(rule.arguments) == 0:
            endpoints_get_sin_args.add(rule.endpoint)

    nuevo_mapa = {}
    for endpoint, func in current_app.view_functions.items():
        if endpoint in endpoints_excluidos or endpoint == 'static' or endpoint not in endpoints_get_sin_args:
            continue

        try:
            codigo_fuente = inspect.getsource(func)
            htmls_render = re.findall(r'render_template\(\s*[\'"]([^\'"]+\.html?)[\'"]', codigo_fuente)
            htmls_otros = re.findall(r'[\'"]([^\'"]+\.html?)[\'"]', codigo_fuente)
            for html in (htmls_render + htmls_otros):
                if html not in nuevo_mapa:
                    nuevo_mapa[html] = endpoint
        except Exception:
            pass

    current_app.config['MAPA_RUTAS_AUTODESCUBIERTO'] = nuevo_mapa
    current_app.config['BQA_FIRMA_VIEW_FUNCTIONS'] = firma_endpoints
    return current_app.config['MAPA_RUTAS_AUTODESCUBIERTO']


@app.route('/router/<modulo>')
@login_required_custom
def router_universal(modulo):
    id_perfil = session.get('id_perfil')
    nombre_perfil = str(session.get('nombre_perfil', session.get('perfil', ''))).strip().lower()
    nit_empresa = str(session.get('empresa_id', '')).strip()
    modulos_comprados = parsear_json_lista(session.get('modulos_activos', []))
    submodulos_activos = parsear_json_lista(session.get('submodulos_activos', []))

    if nombre_perfil == 'administrador_operaciones':
        return redirect('/hub_operaciones/dashboard')

    matriz_activa = _obtener_matriz_activa()
    pkg_asociado = _resolver_paquete_desde_clave(modulo, matriz_activa)
    capacidades_planas = {str(x).strip().lower() for x in (list(modulos_comprados) + list(submodulos_activos)) if x}

    rutas_paquetes_habilitados = {'preoperacional'}
    for clave_pkg, cfg_pkg in matriz_activa.items():
        if empresa_tiene_paquete_activo(clave_pkg):
            rutas_paquetes_habilitados.add(clave_pkg)
            rutas_paquetes_habilitados.add(clave_pkg.lower())
            for al in cfg_pkg.get('aliases_paquete', []):
                rutas_paquetes_habilitados.add(str(al).strip())
                rutas_paquetes_habilitados.add(str(al).strip().lower())
            for sub in cfg_pkg.get('submodulos_incluidos', []):
                rutas_paquetes_habilitados.add(str(sub).strip())
                rutas_paquetes_habilitados.add(str(sub).strip().lower())
            for p_item in cfg_pkg.get('perfiles', []):
                if isinstance(p_item, dict) and p_item.get('perfil'):
                    rutas_paquetes_habilitados.add(str(p_item['perfil']).strip().lower())
                    for p_al in p_item.get('aliases', []):
                        rutas_paquetes_habilitados.add(str(p_al).strip().lower())

    es_nativo = False
    if nit_empresa == '901811727':
        es_nativo = True
    elif pkg_asociado and empresa_tiene_paquete_activo(pkg_asociado):
        es_nativo = True
    elif empresa_tiene_paquete_activo(modulo):
        es_nativo = True
    elif modulo == 'carga' and (empresa_tiene_paquete_activo('FLOTA-CARGA') or 'carga' in capacidades_planas):
        es_nativo = True
    elif modulo == 'avicola' and (
        empresa_tiene_paquete_activo('URE-GLP')
        or bool(capacidades_planas.intersection({'avicola', 'gas', 'ure_glp', 'carga'}))
    ):
        es_nativo = True

    if (
        modulo not in modulos_comprados
        and modulo not in submodulos_activos
        and not es_nativo
        and modulo not in rutas_paquetes_habilitados
        and modulo.lower() not in rutas_paquetes_habilitados
    ):
        flash(f"Tu empresa no tiene habilitado el módulo o submódulo de {modulo.upper()}.", "warning")
        return redirect(url_for('panel_principal'))

    operaciones_busqueda = [modulo]
    if pkg_asociado and pkg_asociado not in operaciones_busqueda:
        operaciones_busqueda.append(pkg_asociado)
    if pkg_asociado == 'URE-GLP' and 'gas' not in operaciones_busqueda:
        operaciones_busqueda.append('gas')

    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    regla_perfil = None
    try:
        for op_cand in operaciones_busqueda:
            if id_perfil:
                cur.execute("""
                    SELECT archivo_destino FROM perfiles
                    WHERE nit = %s AND operacion = %s AND id = %s
                    LIMIT 1
                """, (nit_empresa, op_cand, id_perfil))
                regla_perfil = cur.fetchone()
                if regla_perfil and regla_perfil.get('archivo_destino'):
                    break

            cur.execute("""
                SELECT archivo_destino FROM perfiles
                WHERE nit = %s AND operacion = %s AND perfil = %s
                LIMIT 1
            """, (nit_empresa, op_cand, nombre_perfil))
            regla_perfil = cur.fetchone()
            if regla_perfil and regla_perfil.get('archivo_destino'):
                break
    finally:
        cur.close()

    archivo_destino = None

    if regla_perfil and regla_perfil.get('archivo_destino'):
        archivo_destino = _normalizar_plantilla_legada_glp(regla_perfil['archivo_destino'])
        if modulo.lower() in ('gas', 'glp', 'ure-glp', 'ure_glp') and archivo_destino == 'A_gestion_avicola_offline.html':
            # Evitar bucle desde la tarjeta 'Gestión de GLP' en A_gestion_avicola_offline.html
            if nombre_perfil in ('controlador_glp', 'supervisor_gas', 'controlador_gas'):
                return redirect('/controlador_glp/dashboard')
            archivo_destino = 'B_operador_glp.html'
    else:
        if modulo == 'avicola':
            archivo_destino = 'A_gestion_avicola_offline.html'
        elif modulo.lower() in ('gas', 'glp', 'ure-glp', 'ure_glp'):
            if nombre_perfil in ('controlador_glp', 'supervisor_gas', 'controlador_gas', 'admin_general'):
                return redirect('/controlador_glp/dashboard')
            if nombre_perfil in ('verificador_facturas_glp', 'controlfacturas_gas', 'validador_facturas_glp'):
                return redirect('/glp/facturas')
            archivo_destino = 'B_operador_glp.html'
        elif modulo.lower() == 'facturas_glp':
            return redirect('/glp/facturas')
        else:
            descriptor_perf = resolver_descriptor_perfil_matriz(nombre_perfil)
            if descriptor_perf and (not pkg_asociado or descriptor_perf.get('paquete') == pkg_asociado):
                endpoint_dir = str(descriptor_perf.get('endpoint_directo') or '').strip()
                ruta_dir = str(descriptor_perf.get('ruta_directa') or '').strip()
                if endpoint_dir and endpoint_dir in current_app.view_functions:
                    return redirect(url_for(endpoint_dir))
                if ruta_dir and descriptor_perf.get('accion_enrutamiento') == 'redirect':
                    return redirect(ruta_dir)
                archivo_destino = _normalizar_plantilla_legada_glp(descriptor_perf.get('archivo'))

            if not archivo_destino and modulo.lower() in rutas_paquetes_habilitados:
                desc_mod_como_perfil = resolver_descriptor_perfil_matriz(modulo.lower())
                if desc_mod_como_perfil:
                    endpoint_m = str(desc_mod_como_perfil.get('endpoint_directo') or '').strip()
                    ruta_m = str(desc_mod_como_perfil.get('ruta_directa') or '').strip()
                    if endpoint_m and endpoint_m in current_app.view_functions:
                        return redirect(url_for(endpoint_m))
                    if ruta_m and desc_mod_como_perfil.get('accion_enrutamiento') == 'redirect':
                        return redirect(ruta_m)
                    archivo_destino = _normalizar_plantilla_legada_glp(desc_mod_como_perfil.get('archivo'))

            if not archivo_destino and modulo == 'webmaster_main' and nit_empresa == '901811727':
                return redirect('/hub_gerencia_baquia.html')

    if not archivo_destino or archivo_destino == 'panel_principal.html':
        return redirect(url_for('panel_principal'))

    if archivo_destino == 'B_controladorgas.html':
        return redirect('/controlador_glp/dashboard')

    mapa_sistema = ejecutar_escaneo_introspeccion()

    if archivo_destino in mapa_sistema:
        return redirect(url_for(mapa_sistema[archivo_destino]))
    elif not archivo_destino.endswith((".html", ".htm")) and archivo_destino in current_app.view_functions:
        return redirect(url_for(archivo_destino))
    else:
        ruta_tpl = os.path.join(current_app.root_path, 'templates', archivo_destino)
        if not os.path.isfile(ruta_tpl):
            return redirect(url_for('panel_principal'))

        return render_template(
            archivo_destino,
            nombre=session.get('nombre'),
            usuario=session.get('nombre'),
            empresa=session.get('empresa'),
            empresa_id=nit_empresa,
            perfil=nombre_perfil,
            nit=nit_empresa,
            modulos_activos=modulos_comprados,
            submodulos_activos=submodulos_activos
        )


# ==============================================================================
# 8.5 ONBOARDING TRANSACCIONAL ATÓMICO (SAAS / GESTIÓN ENERGÉTICA / AMBOS)
# ==============================================================================
@app.route('/api/admin/onboarding_empresa', methods=['POST'])
@login_required_custom
def onboarding_empresa():
    """
    Wizard de Onboarding Multi-Tenant (4 pasos) restringido al Super-Tenant 901811727 (Ley 1).
    Soporta clientes de Software SaaS, clientes de Gestión Energética (URE-GLP) o híbridos:
      1. Alta de empresa con `empresas.URE_GLP` sincronizado y `submodulos_activos` JSON.
      2. Inserción en `modulos_empresas_autorizadas`.
      3. Aprovisionamiento determinista de perfiles del paquete + `admin_general` + `administrador_operaciones`.
      4. Creación del usuario administrador inicial vinculado por `id_perfil`.
    """
    if not _es_admin_corporativo_sesion():
        return jsonify(
            success=False,
            message="Acceso denegado: Se requieren privilegios de Administración Corporativa BQA-ONE."
        ), 403

    data = request.get_json(force=True, silent=True) or {}
    nombre_comercial = str(data.get('nombre_comercial') or '').strip()
    nit = str(data.get('nit') or '').strip()
    modulos_raw = parsear_json_lista(data.get('modulos', []))
    submodulos_raw = parsear_json_lista(data.get('submodulos', []))

    usuario_cedula = str(data.get('usuario_cedula') or '').strip()
    usuario_nombre = str(data.get('usuario_nombre') or '').strip()
    usuario_password = data.get('usuario_password')

    if not all([nombre_comercial, nit, usuario_cedula, usuario_nombre, usuario_password]):
        return jsonify(
            success=False,
            message="Faltan datos obligatorios (NIT, Nombre Comercial o credenciales del Administrador Inicial)."
        ), 400

    matriz_activa = _obtener_matriz_activa(refrescar=True)

    paquetes_validos = []
    for mod in (modulos_raw + submodulos_raw):
        pkg_res = _resolver_paquete_desde_clave(mod, matriz_activa)
        if pkg_res and pkg_res in matriz_activa and pkg_res not in paquetes_validos:
            paquetes_validos.append(pkg_res)

    flag_saas_req = data.get('es_cliente_saas')
    flag_ener_req = data.get('es_cliente_energetico')
    if flag_ener_req is not None and str(flag_ener_req).strip() != '' and not _interpretar_bandera_booleana(flag_ener_req):
        paquetes_validos = [
            p for p in paquetes_validos
            if obtener_categoria_paquete(p, matriz=matriz_activa) != 'SERVICIO_ENERGETICO'
        ]
    if flag_saas_req is not None and str(flag_saas_req).strip() != '' and not _interpretar_bandera_booleana(flag_saas_req):
        paquetes_validos = [
            p for p in paquetes_validos
            if obtener_categoria_paquete(p, matriz=matriz_activa) != 'SAAS'
        ]

    submodulos_expandidos = []
    for pkg in paquetes_validos:
        if pkg not in submodulos_expandidos:
            submodulos_expandidos.append(pkg)
        for s_inc in matriz_activa[pkg].get('submodulos_incluidos', []):
            if s_inc and s_inc not in submodulos_expandidos:
                submodulos_expandidos.append(s_inc)

    for s_extra in submodulos_raw:
        s_trim = str(s_extra or '').strip()
        pkg_extra = _resolver_paquete_desde_clave(s_trim, matriz_activa)
        if s_trim and not pkg_extra and s_trim not in submodulos_expandidos:
            submodulos_expandidos.append(s_trim)

    tipo_empresa_sql = 'webmaster' if nit == '901811727' else 'general'
    mapa_ure = obtener_columnas_ure_paquetes(paquetes_validos, matriz=matriz_activa)
    ure_glp_sql = int(mapa_ure.get('URE_GLP', 0))
    clasificados_onb = clasificar_paquetes_por_categoria(paquetes_validos, matriz=matriz_activa)

    data_auditoria = {
        'nit': nit,
        'nombre_comercial': nombre_comercial,
        'ure_glp': ure_glp_sql,
        'paquetes_saas': clasificados_onb['saas'],
        'paquetes_energeticos': clasificados_onb['energeticos'],
        'paquetes_asignados': paquetes_validos,
        'submodulos_activos': submodulos_expandidos,
        'usuario_cedula': usuario_cedula,
        'usuario_nombre': usuario_nombre,
        'usuario_password': '***PROTEGIDO***'
    }

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            tiene_ure_col = _empresas_tiene_ure_glp(cur)

            # Bloqueo Pesimista (FOR UPDATE) para prevenir colisiones de NIT o Razón Social en alta concurrente
            cur.execute("SELECT nit FROM empresas WHERE nit = %s FOR UPDATE", (nit,))
            if cur.fetchone():
                mysql.connection.rollback()
                return jsonify(success=False, message=f"Ya existe una empresa registrada con el NIT {nit}."), 400

            cur.execute("SELECT nit FROM empresas WHERE nombre_comercial = %s FOR UPDATE", (nombre_comercial,))
            if cur.fetchone():
                mysql.connection.rollback()
                return jsonify(
                    success=False,
                    message=f"Ya existe una empresa con el Nombre Comercial '{nombre_comercial}'."
                ), 400

            # Paso 1: Alta de Empresa sincronizando columna URE_GLP
            if tiene_ure_col:
                cur.execute(
                    "INSERT INTO empresas (nombre_comercial, nit, tipo_empresa, URE_GLP, submodulos_activos) "
                    "VALUES (%s, %s, %s, %s, %s)",
                    (
                        nombre_comercial,
                        nit,
                        tipo_empresa_sql,
                        ure_glp_sql,
                        json.dumps(submodulos_expandidos, ensure_ascii=False)
                    )
                )
            else:
                cur.execute(
                    "INSERT INTO empresas (nombre_comercial, nit, tipo_empresa, submodulos_activos) "
                    "VALUES (%s, %s, %s, %s)",
                    (
                        nombre_comercial,
                        nit,
                        tipo_empresa_sql,
                        json.dumps(submodulos_expandidos, ensure_ascii=False)
                    )
                )

            # Paso 2: Paquetes Activos en modulos_empresas_autorizadas y Aprovisionamiento de Perfiles de la Matriz
            modulos_bd_insertar = []
            for pkg in paquetes_validos:
                if pkg not in modulos_bd_insertar:
                    modulos_bd_insertar.append(pkg)
                mods_decl = matriz_activa[pkg].get('modulos_bd_incluidos', [])
                if mods_decl:
                    for m_decl in mods_decl:
                        m_str = str(m_decl or '').strip()
                        if m_str and m_str not in modulos_bd_insertar:
                            modulos_bd_insertar.append(m_str)
                else:
                    for sub_cand in matriz_activa[pkg].get('submodulos_incluidos', []):
                        sub_str = str(sub_cand or '').strip()
                        if sub_str and sub_str != pkg:
                            if sub_str not in modulos_bd_insertar:
                                modulos_bd_insertar.append(sub_str)
                            break

            for mod_ins in modulos_bd_insertar:
                cur.execute(
                    "INSERT INTO modulos_empresas_autorizadas (id_empresa, modulo, estatus) "
                    "VALUES (%s, %s, 'activo')",
                    (nit, mod_ins)
                )

            for pkg in paquetes_validos:
                for p in matriz_activa[pkg].get('perfiles', []):
                    cur.execute(
                        "SELECT id FROM perfiles WHERE nit = %s AND operacion = %s AND perfil = %s FOR UPDATE",
                        (nit, p['operacion'], p['perfil'])
                    )
                    if not cur.fetchone():
                        cur.execute("""
                            INSERT INTO perfiles
                            (empresa, nit, operacion, perfil, archivo_destino, tipo_modulo, rol_base, paquete)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                        """, (
                            nombre_comercial,
                            nit,
                            p['operacion'],
                            p['perfil'],
                            p['archivo'],
                            p.get('tipo_modulo', 'operativo'),
                            p.get('rol_base', 'operador'),
                            p.get('paquete', pkg)
                        ))

            # Paso 3: Perfiles Administrativos Transversales (admin_general + administrador_operaciones)
            archivo_destino_def = 'A_dashboard_universal.html'
            if paquetes_validos:
                ctrls_p0 = matriz_activa.get(paquetes_validos[0], {}).get('controladores_hub', [])
                if ctrls_p0 and ctrls_p0[0].get('archivo'):
                    archivo_destino_def = ctrls_p0[0]['archivo']

            cur.execute("""
                INSERT INTO perfiles
                (empresa, nit, operacion, perfil, archivo_destino, tipo_modulo, rol_base, paquete)
                VALUES (%s, %s, 'admin', 'admin_general', %s, 'administrativo', 'administrador', NULL)
            """, (nombre_comercial, nit, archivo_destino_def))
            id_perfil_admin = cur.lastrowid

            cur.execute("""
                INSERT INTO perfiles
                (empresa, nit, operacion, perfil, archivo_destino, tipo_modulo, rol_base, paquete)
                VALUES (%s, %s, 'operaciones', 'administrador_operaciones', 'B_hub_operaciones.html', 'administrativo', 'administrador', NULL)
            """, (nombre_comercial, nit))

            # Paso 4: Usuario Administrador Inicial vinculado a su id_perfil (adaptado al esquema real de usuarios)
            cur.execute(
                "SELECT id FROM usuarios WHERE cedula = %s AND empresa_id = %s FOR UPDATE",
                (usuario_cedula, nit)
            )
            if cur.fetchone():
                mysql.connection.rollback()
                return jsonify(
                    success=False,
                    message=f"Ya existe un usuario con la cédula {usuario_cedula} para el NIT {nit}."
                ), 400

            hashed_pw = bcrypt.generate_password_hash(usuario_password).decode('utf-8')
            cols_usuarios = _obtener_columnas_tabla_usuarios(cur)

            columnas_insert = ['cedula', 'nombre', 'empresa_id', 'id_perfil', 'perfil', 'password']
            valores_insert = [usuario_cedula, usuario_nombre, nit, id_perfil_admin, 'admin_general', hashed_pw]

            if 'empresa' in cols_usuarios:
                columnas_insert.append('empresa')
                valores_insert.append(nombre_comercial)
            if 'tipo_usuario' in cols_usuarios:
                columnas_insert.append('tipo_usuario')
                valores_insert.append('webmaster' if nit == '901811727' else 'cliente')
            if 'clase' in cols_usuarios:
                columnas_insert.append('clase')
                valores_insert.append('admin')

            cols_sql = ", ".join(columnas_insert)
            placeholders_sql = ", ".join(["%s"] * len(valores_insert))
            cur.execute(
                f"INSERT INTO usuarios ({cols_sql}) VALUES ({placeholders_sql})",
                tuple(valores_insert)
            )

            # Auditoría Global BQA-ONE atómica en la misma transacción (Ley 8)
            registrar_operacion_bqa(
                cur,
                'ONBOARDING_EMPRESA',
                data_auditoria,
                empresa_override=nombre_comercial,
                empresa_id_override=nit
            )

            mysql.connection.commit()
            cur.close()
            cur = None

            registrar_auditoria(
                empresa_id=nit,
                empresa_nombre=nombre_comercial,
                modulo='Onboarding',
                usuario=f"{session.get('cedula')} - {session.get('nombre')}",
                accion='CREACION_EMPRESA_COMPLETA',
                detalle=json.dumps(data_auditoria, ensure_ascii=False),
                nivel='INFO'
            )

            return jsonify(
                success=True,
                message="Onboarding transaccional completado exitosamente con sus Paquetes y Servicios asignados.",
                empresa={
                    'nit': nit,
                    'nombre_comercial': nombre_comercial,
                    'ure_glp': ure_glp_sql,
                    'es_cliente_saas': bool(clasificados_onb['saas']),
                    'es_cliente_energetico': bool(clasificados_onb['energeticos'] or ure_glp_sql == 1),
                    'paquetes_activos': paquetes_validos,
                    'submodulos_activos': submodulos_expandidos
                }
            )
        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia_mysql(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify(success=False, message=f"Error en Onboarding: {str(e)}"), 500
        finally:
            if cur:
                cur.close()

    return jsonify(success=False, message="Error de concurrencia en Onboarding. Intente nuevamente."), 500


# ==============================================================================
# 9. CIERRE DE SESIÓN Y CONSULTA DE PAQUETES DISPONIBLES
# ==============================================================================
@app.route('/logout')
def logout():
    session.clear()
    return redirect(url_for('index'))


@app.route('/api/modulos_sistema_disponibles')
@login_required_custom
def api_modulos_sistema_disponibles():
    matriz_activa = _obtener_matriz_activa(refrescar=True)
    resp = jsonify(
        success=True,
        modulos=list(matriz_activa.keys()),
        matriz=matriz_activa
    )
    resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
    return resp


# ==============================================================================
# 10. BLOQUE DE EJECUCIÓN LOCAL
# ==============================================================================
if __name__ == '__main__':
    if not os.path.exists(app.static_folder):
        print(f"ADVERTENCIA: Carpeta static no detectada en: {app.static_folder}")

    app.run(debug=True, port=5002)