# MÓDULO: UNIVERSAL | SUBMÓDULO: HUB_OPERACIONES | CONDICIÓN: OBLIGATORIO | TIPO: 1
# app/blueprints/B_bp_hub_operaciones.py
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
    parsear_json_lista,
    obtener_matriz_maestra_activa,
    extraer_paquetes_activos_lista,
    clasificar_paquetes_por_categoria,
    normalizar_clave_controlador,
    obtener_modulos_habilitados_usuario_sesion,
    empresa_tiene_paquete_activo
)

bp_hub_operaciones = Blueprint('hub_operaciones', __name__)


# ==============================================================================
# MIDDLEWARE DE JERARQUÍA Y AISLAMIENTO MULTI-TENANT (HUB DE OPERACIONES)
# ==============================================================================
def hub_operaciones_required(f):
    """
    Protege el acceso al Hub de Operaciones.
    Exclusivo para el rol 'administrador_operaciones' (y Super-Tenant 901811727
    o 'admin_general' en funciones de supervisión), garantizando que los perfiles
    OPERADOR_* y CONTROLADOR_* ingresen directo a sus vistas sin pasar por tarjetas.
    """
    @wraps(f)
    def decorated_function(*args, **kwargs):
        perfil = str(session.get('nombre_perfil', session.get('perfil', ''))).strip().lower()
        tipo_empresa = str(session.get('tipo_empresa', '')).strip().lower()
        empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()

        es_corporativo = (empresa_id == '901811727' or 'webmaster' in tipo_empresa)
        perfiles_autorizados_hub = {
            'administrador_operaciones',
            'admin_general',
            'gerente_bqa',
            'webmaster',
            'webmaster_admin'
        }

        if perfil not in perfiles_autorizados_hub and not es_corporativo:
            if request.is_json or request.headers.get('X-Requested-With') == 'XMLHttpRequest':
                return jsonify({
                    'success': False,
                    'status': 'error',
                    'message': 'Acceso denegado: Se requiere perfil de Administrador de Operaciones.'
                }), 403
            flash('Acceso denegado: Su perfil ingresa directamente a su módulo asignado.', 'warning')
            return redirect(url_for('panel_principal'))

        return f(*args, **kwargs)
    return decorated_function


# ==============================================================================
# SINCRONIZACIÓN EN CALIENTE Y RESOLUCIÓN GRANULAR DE TARJETAS CONTROLADOR
# ==============================================================================
def _empresas_tiene_columna_ure_glp(cur):
    """Verifica y cachea en current_app.config si la tabla `empresas` posee `URE_GLP` (Ley 2)."""
    if 'HUB_OP_EMPRESAS_TIENE_URE_GLP' in current_app.config:
        return current_app.config['HUB_OP_EMPRESAS_TIENE_URE_GLP']
    try:
        cur.execute("SHOW COLUMNS FROM empresas LIKE 'URE_GLP'")
        existe = bool(cur.fetchone())
    except Exception:
        existe = False
    current_app.config['HUB_OP_EMPRESAS_TIENE_URE_GLP'] = existe
    return existe


def _sincronizar_permisos_sesion_inquilino():
    """
    Refresca desde base de datos (con aislamiento Multi-Tenant estricto Ley 1 y
    refresco de snapshot InnoDB Ley 5) los paquetes SaaS activos, el estado del
    servicio energético `empresas.URE_GLP` y la columna JSON
    `usuarios.modulos_habilitados_usuario` del usuario autenticado.
    """
    usuario_id = session.get('usuario_id')
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()

    if not usuario_id or not empresa_id:
        return

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        matriz_activa = obtener_matriz_maestra_activa()
        tiene_ure_col = _empresas_tiene_columna_ure_glp(cur)

        if tiene_ure_col:
            cur.execute(
                "SELECT nombre_comercial, submodulos_activos, URE_GLP FROM empresas WHERE nit = %s LIMIT 1",
                (empresa_id,)
            )
        else:
            cur.execute(
                "SELECT nombre_comercial, submodulos_activos FROM empresas WHERE nit = %s LIMIT 1",
                (empresa_id,)
            )
        row_emp = cur.fetchone()
        submods_empresa = []
        ure_glp_bd = False

        if row_emp:
            if row_emp.get('nombre_comercial'):
                session['empresa'] = row_emp['nombre_comercial']
            submods_empresa = parsear_json_lista(row_emp.get('submodulos_activos'))
            if tiene_ure_col:
                ure_glp_bd = row_emp.get('URE_GLP') in (1, True, '1')

        cur.execute(
            "SELECT modulo FROM modulos_empresas_autorizadas WHERE id_empresa = %s AND estatus = 'activo'",
            (empresa_id,)
        )
        rows_mod = cur.fetchall() or []
        mods_empresa = [
            str(r['modulo']).strip() for r in rows_mod if r.get('modulo')
        ]

        if empresa_id == '901811727':
            paquetes_activos = list(matriz_activa.keys())
        else:
            semillas_paquetes = list(mods_empresa) + list(submods_empresa)
            if ure_glp_bd:
                semillas_paquetes.append('URE-GLP')
            paquetes_activos = extraer_paquetes_activos_lista(semillas_paquetes)

        es_ure_glp_activo = bool(
            ure_glp_bd or 'URE-GLP' in paquetes_activos or empresa_id == '901811727'
        )
        if es_ure_glp_activo:
            for token_glp in ('URE-GLP', 'gas', 'avicola'):
                if token_glp not in mods_empresa:
                    mods_empresa.append(token_glp)
                if token_glp not in submods_empresa:
                    submods_empresa.append(token_glp)

        clasificados = clasificar_paquetes_por_categoria(paquetes_activos, matriz=matriz_activa)

        session['modulos_activos'] = mods_empresa
        session['submodulos_activos'] = submods_empresa
        session['paquetes_activos'] = paquetes_activos
        session['ure_glp'] = 1 if es_ure_glp_activo else 0
        session['es_cliente_saas'] = bool(clasificados['saas'])
        session['es_cliente_energetico'] = bool(clasificados['energeticos'] or es_ure_glp_activo)

        cur.execute(
            "SELECT modulos_habilitados_usuario FROM usuarios WHERE id = %s AND empresa_id = %s LIMIT 1",
            (usuario_id, empresa_id)
        )
        row_usr = cur.fetchone()
        if row_usr is not None:
            permisos_norm = []
            for item in parsear_json_lista(row_usr.get('modulos_habilitados_usuario')):
                canon = normalizar_clave_controlador(item)
                if canon and canon not in permisos_norm:
                    permisos_norm.append(canon)
            session['modulos_habilitados_usuario'] = permisos_norm
    except Exception as e:
        print(f"Aviso sincronizando permisos en Hub de Operaciones: {e}")
    finally:
        if cur:
            cur.close()


def _construir_tarjetas_hub_usuario():
    """
    Cruza los paquetes activos contratados por la empresa en `MATRIZ_MAESTRA`
    (tanto de la división Software `SAAS` como de `SERVICIO_ENERGETICO` `URE-GLP`)
    con los permisos granulares asignados al usuario en `modulos_habilitados_usuario`.
    Solo retorna las tarjetas CONTROLADOR habilitadas simultáneamente para la
    empresa y para el usuario en sesión.
    """
    matriz_maestra = obtener_matriz_maestra_activa()
    perfil = str(session.get('nombre_perfil', session.get('perfil', ''))).strip().lower()
    tipo_empresa = str(session.get('tipo_empresa', '')).strip().lower()
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()

    es_corporativo = (empresa_id == '901811727' or 'webmaster' in tipo_empresa)
    habilitados_usuario = set(obtener_modulos_habilitados_usuario_sesion())

    orden_paquetes = ['FLOTA-CARGA', 'WMS', 'MANTENIMIENTO', 'URE-GLP']
    claves_recorridas = [p for p in orden_paquetes if p in matriz_maestra] + [
        k for k in matriz_maestra.keys() if k not in orden_paquetes
    ]

    tarjetas_autorizadas = []
    paquetes_activos_empresa = []
    claves_tarjetas_agregadas = set()

    for clave_paquete in claves_recorridas:
        info_paquete = matriz_maestra.get(clave_paquete) or {}
        if not empresa_tiene_paquete_activo(clave_paquete):
            continue

        categoria_pkg = str(
            info_paquete.get('categoria')
            or ('SERVICIO_ENERGETICO' if clave_paquete.startswith('URE-') else 'SAAS')
        ).strip().upper()
        chip_def = 'pkg-ure-glp' if categoria_pkg == 'SERVICIO_ENERGETICO' else (
            'pkg-flota-carga' if clave_paquete == 'FLOTA-CARGA' else (
                'pkg-wms' if clave_paquete == 'WMS' else (
                    'pkg-mantenimiento' if clave_paquete == 'MANTENIMIENTO' else 'pkg-generic'
                )
            )
        )
        badge_def = 'bg-danger' if categoria_pkg == 'SERVICIO_ENERGETICO' else 'bg-info text-dark'

        chip_class_pkg = str(info_paquete.get('chip_class') or chip_def).strip()
        badge_class_pkg = str(info_paquete.get('badge_class') or badge_def).strip()
        icono_pkg = str(
            info_paquete.get('icono') or ('🔥' if categoria_pkg == 'SERVICIO_ENERGETICO' else '📦')
        ).strip()

        paquetes_activos_empresa.append({
            'clave': clave_paquete,
            'nombre_comercial': info_paquete.get('nombre_comercial', clave_paquete),
            'categoria': categoria_pkg,
            'icono': icono_pkg,
            'chip_class': chip_class_pkg,
            'badge_class': badge_class_pkg
        })

        for ctrl in info_paquete.get('controladores_hub', []):
            clave_ctrl_canon = normalizar_clave_controlador(ctrl.get('clave'))
            if not clave_ctrl_canon or clave_ctrl_canon in claves_tarjetas_agregadas:
                continue

            # Regla estricta de permisos granulares:
            # - administrador_operaciones: exige autorización explícita en modulos_habilitados_usuario.
            # - Super-Tenant corporativo (901811727): permite visualización completa si no tiene filtro restringido.
            # - admin_general legacy: si posee lista granular la respeta; si no, muestra los controladores activos del inquilino.
            tiene_permiso_usuario = False
            if perfil == 'administrador_operaciones':
                tiene_permiso_usuario = (clave_ctrl_canon in habilitados_usuario)
            elif es_corporativo:
                tiene_permiso_usuario = (
                    True if not habilitados_usuario else (clave_ctrl_canon in habilitados_usuario)
                )
            elif perfil == 'admin_general':
                tiene_permiso_usuario = (
                    True if not habilitados_usuario else (clave_ctrl_canon in habilitados_usuario)
                )

            if tiene_permiso_usuario:
                claves_tarjetas_agregadas.add(clave_ctrl_canon)
                tarjetas_autorizadas.append({
                    'clave': clave_ctrl_canon,
                    'nombre': ctrl.get('nombre', clave_ctrl_canon),
                    'icono': ctrl.get('icono') or icono_pkg or '⚙️',
                    'ruta': ctrl.get('ruta', '#'),
                    'archivo': ctrl.get('archivo', ''),
                    'paquete': clave_paquete,
                    'paquete_nombre': info_paquete.get('nombre_comercial', clave_paquete),
                    'categoria': str(ctrl.get('categoria') or categoria_pkg).strip().upper(),
                    'chip_class': str(ctrl.get('chip_class') or chip_class_pkg).strip(),
                    'badge_class': str(ctrl.get('badge_class') or badge_class_pkg).strip(),
                    'descripcion': ctrl.get('descripcion', '')
                })

    return tarjetas_autorizadas, paquetes_activos_empresa


# ==============================================================================
# RUTAS DEL HUB DE OPERACIONES (HTML + API ANTI-CACHÉ)
# ==============================================================================
@bp_hub_operaciones.route('/hub_operaciones/dashboard', methods=['GET'])
@bp_hub_operaciones.route('/B_hub_operaciones.html', methods=['GET'])
@login_required_custom
@hub_operaciones_required
def dashboard():
    """
    Renderiza el Hub de Operaciones para el perfil ADMINISTRADOR_OPERACIONES,
    mostrando únicamente las tarjetas de controladores (SaaS y/o Gestión Energética GLP)
    habilitadas simultáneamente para el inquilino y para el usuario.
    """
    _sincronizar_permisos_sesion_inquilino()
    tarjetas_controladores, paquetes_empresa = _construir_tarjetas_hub_usuario()

    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
    nombre_usuario = session.get('nombre', 'Administrador de Operaciones')
    empresa_nombre = session.get('empresa', 'Empresa')
    perfil_activo = str(session.get('nombre_perfil', session.get('perfil', 'administrador_operaciones'))).strip()

    url_volver_hub = (
        '/hub_gerencia_baquia.html'
        if empresa_id == '901811727'
        else '/hub_administracion/dashboard'
    )

    html = render_template(
        'B_hub_operaciones.html',
        nit=empresa_id,
        empresa=empresa_nombre,
        usuario=nombre_usuario,
        nombre=nombre_usuario,
        perfil=perfil_activo,
        tarjetas_controladores=tarjetas_controladores,
        paquetes_empresa=paquetes_empresa,
        modulos_habilitados_usuario=session.get('modulos_habilitados_usuario', []),
        url_volver_hub=url_volver_hub
    )

    resp = make_response(html)
    resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
    resp.headers['Pragma'] = 'no-cache'
    resp.headers['Expires'] = '0'
    return resp


@bp_hub_operaciones.route('/api/hub_operaciones/mis_modulos', methods=['GET'])
@login_required_custom
@hub_operaciones_required
def api_mis_modulos_hub():
    """
    Endpoint JSON en tiempo real para consultar las tarjetas CONTROLADOR
    autorizadas al usuario en el Hub de Operaciones sin caché intermedia.
    """
    _sincronizar_permisos_sesion_inquilino()
    tarjetas_controladores, paquetes_empresa = _construir_tarjetas_hub_usuario()

    resp = jsonify({
        'success': True,
        'empresa_id': str(session.get('empresa_id') or session.get('nit') or '').strip(),
        'perfil': str(session.get('nombre_perfil', session.get('perfil', ''))).strip().lower(),
        'es_cliente_saas': bool(session.get('es_cliente_saas')),
        'es_cliente_energetico': bool(session.get('es_cliente_energetico')),
        'paquetes_activos': paquetes_empresa,
        'tarjetas': tarjetas_controladores
    })
    resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
    resp.headers['Pragma'] = 'no-cache'
    resp.headers['Expires'] = '0'
    return resp