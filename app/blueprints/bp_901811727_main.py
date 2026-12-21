# MÓDULO: WEBMASTER_BQAONE | SUBMÓDULO: MAIN_ROUTER | CONDICIÓN: OBLIGATORIO | TIPO: 1
# app/blueprints/bp_901811727_main.py
import MySQLdb.cursors
from flask import (
    Blueprint,
    render_template,
    session,
    redirect,
    url_for,
    flash,
    current_app,
    make_response
)
from app import mysql
from app.forms import RegistroUsuarioForm
from app.utils import (
    login_required_custom,
    parsear_json_lista,
    obtener_matriz_maestra_activa,
    normalizar_clave_paquete
)

bp_main = Blueprint('bp_901811727_main', __name__)


# ==============================================================================
# GOBERNANZA MULTI-TENANT CORPORATIVA Y RESOLUCIÓN DINÁMICA DE PAQUETES (LEYES 1 Y 2)
# ==============================================================================
def _es_inquilino_corporativo():
    """
    Verifica estrictamente que la sesión activa pertenezca al Super-Tenant Corporativo
    Baquía-EMS SAS (NIT 901811727) o posea clasificación explícita webmaster (Ley 1).
    """
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
    tipo_empresa = str(session.get('tipo_empresa') or '').strip().lower()
    return empresa_id == '901811727' or 'webmaster' in tipo_empresa


def _validar_acceso_submodulo(roles_permitidos):
    """
    Valida si el perfil en sesión pertenece al Super-Tenant Corporativo (901811727)
    y cuenta con rol autorizado para acceder al submódulo administrativo/corporativo.
    Impide que un 'admin_general' o 'administrador_operaciones' de una empresa cliente
    acceda a vistas internas de Baquía (Ley 1 + Ley 3).
    """
    if not _es_inquilino_corporativo():
        return False

    perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()

    roles_gerenciales_corporativos = {
        'gerente_bqa',
        'webmaster',
        'webmaster_admin',
        'admin_general'
    }

    if empresa_id == '901811727' and (perfil in roles_gerenciales_corporativos or 'webmaster' in perfil):
        return True

    if perfil in ('gerente_bqa', 'webmaster', 'webmaster_admin'):
        return True

    return perfil in roles_permitidos


def _resolver_paquete_desde_item_matriz(valor, matriz):
    """
    Resuelve dinámicamente cualquier clave, alias o submódulo hacia su paquete
    canónico registrado en MATRIZ_MAESTRA. Retorna '' si pertenece a servicios
    independientes fuera de paquetes SaaS (ej. gas/GLP, carga/báscula, avicola, URE_GLP).
    """
    texto = str(valor or '').strip()
    if not texto:
        return ''

    pkg_directo = normalizar_clave_paquete(texto)
    if pkg_directo and pkg_directo in matriz:
        return pkg_directo

    val_up = texto.upper()
    val_low = texto.lower()
    if val_up in matriz:
        return val_up

    for pkg_key, pkg_cfg in (matriz or {}).items():
        clave_canon = str(pkg_key).strip().upper()
        aliases = [str(a).strip().lower() for a in pkg_cfg.get('aliases_paquete', []) if str(a or '').strip()]
        submods = [str(s).strip().lower() for s in pkg_cfg.get('submodulos_incluidos', []) if str(s or '').strip()]
        if val_low in aliases or val_low in submods:
            return clave_canon

    return ''


def _construir_claves_derivadas_matriz(matriz):
    """
    Construye dinámicamente el conjunto de todas las claves, aliases y submódulos
    pertenecientes a los paquetes registrados actualmente en MATRIZ_MAESTRA.
    """
    claves = set()
    for pkg_key, pkg_cfg in (matriz or {}).items():
        k_str = str(pkg_key or '').strip()
        if not k_str:
            continue
        claves.add(k_str)
        claves.add(k_str.upper())
        claves.add(k_str.lower())
        claves.add(k_str.lower().replace('-', '_'))
        claves.add(k_str.lower().replace('_', '-'))

        for al in pkg_cfg.get('aliases_paquete', []):
            al_str = str(al or '').strip()
            if al_str:
                claves.add(al_str)
                claves.add(al_str.lower())

        for sub in pkg_cfg.get('submodulos_incluidos', []):
            sub_str = str(sub or '').strip()
            if sub_str:
                claves.add(sub_str)
                claves.add(sub_str.lower())

    return claves


def _resolver_paquetes_y_modulos_empresa(mods_raw, submodulos_lista, matriz_activa=None, es_super_tenant=False):
    """
    Normaliza de forma 100% dinámica los módulos y submódulos activos de cada inquilino
    contra `current_app.config['MATRIZ_MAESTRA']` (soportando cualquier nuevo paquete
    sin modificar código), conservando intactos los servicios independientes
    (gas/GLP, carga/báscula, avicola, mermas, URE_*) y sin variables globales (Ley 2).
    """
    matriz = matriz_activa if isinstance(matriz_activa, dict) else obtener_matriz_maestra_activa()
    claves_paquetes = _construir_claves_derivadas_matriz(matriz)

    mapa_servicios_default = {
        'glp': 'gas',
        'gas': 'gas',
        'supervisorgas': 'gas',
        'gestion_carga': 'carga',
        'gestionavicola_bp': 'carga',
        'carga': 'carga',
        'gestion_mermas': 'mermas',
        'mermas': 'mermas',
        'ventas': 'ventas',
        'administracion': 'administracion',
        'avicola': 'avicola'
    }
    mapa_servicios = current_app.config.setdefault(
        'BQA_MAIN_MAPA_SERVICIOS_INDEPENDIENTES',
        mapa_servicios_default
    )

    combinados_raw = list(dict.fromkeys((mods_raw or []) + (submodulos_lista or [])))
    paquetes_detectados = []
    servicios_independientes = []
    modulos_norm = []

    if es_super_tenant:
        for pkg_k in matriz.keys():
            if pkg_k not in paquetes_detectados:
                paquetes_detectados.append(pkg_k)
            if pkg_k not in modulos_norm:
                modulos_norm.append(pkg_k)

    for item in combinados_raw:
        clave = str(item or '').strip()
        if not clave:
            continue

        pkg_res = _resolver_paquete_desde_item_matriz(clave, matriz)
        if pkg_res and pkg_res in matriz:
            if pkg_res not in paquetes_detectados:
                paquetes_detectados.append(pkg_res)
            if pkg_res not in modulos_norm:
                modulos_norm.append(pkg_res)
        elif clave not in claves_paquetes and clave.lower() not in claves_paquetes:
            traducido = mapa_servicios.get(clave, mapa_servicios.get(clave.lower(), clave))
            if traducido not in servicios_independientes:
                servicios_independientes.append(traducido)
            if traducido not in modulos_norm:
                modulos_norm.append(traducido)

    paquetes_activos = [k for k in matriz.keys() if k in paquetes_detectados] + [
        p for p in paquetes_detectados if p not in matriz
    ]
    sub_unificados = list(dict.fromkeys(paquetes_activos + modulos_norm + combinados_raw))

    return paquetes_activos, modulos_norm, sub_unificados, servicios_independientes


def _obtener_datos_base():
    """
    Extrae la lista enriquecida de empresas (con sus paquetes dinámicos de MATRIZ_MAESTRA,
    servicios independientes, conteo de usuarios/perfiles y bandera de protección corporativa),
    clientes, clasificaciones de tipo_empresa y matriz maestra activa para inyección segura en Jinja2.
    """
    if not _es_inquilino_corporativo():
        return [], [], [], {}

    cur = None
    try:
        # Refresco de snapshot transaccional InnoDB para lectura actualizada en tiempo real (Ley 5)
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        matriz_activa = obtener_matriz_maestra_activa(refrescar=True)

        # 1. Obtener empresas con sus módulos autorizados y submódulos Plug & Play
        cur.execute("""
            SELECT MAX(e.id) AS id,
                   e.nit,
                   e.nombre_comercial,
                   e.tipo_empresa,
                   GROUP_CONCAT(m.modulo) AS modulos,
                   e.submodulos_activos
            FROM empresas e
            LEFT JOIN modulos_empresas_autorizadas m
              ON e.nit = m.id_empresa AND m.estatus = 'activo'
            WHERE e.nit IS NOT NULL
            GROUP BY e.nit, e.nombre_comercial, e.tipo_empresa, e.submodulos_activos
            ORDER BY e.nombre_comercial ASC
        """)
        data_empresas = cur.fetchall() or []

        # 2. Conteo agregado de usuarios por empresa (Multi-Tenant por empresa_id)
        cur.execute("""
            SELECT empresa_id, COUNT(*) AS total
            FROM usuarios
            WHERE empresa_id IS NOT NULL
            GROUP BY empresa_id
        """)
        mapa_usuarios = {
            str(r['empresa_id']).strip(): int(r['total'] or 0)
            for r in (cur.fetchall() or [])
            if r.get('empresa_id') is not None
        }

        # 3. Conteo agregado de perfiles por empresa (Multi-Tenant por nit)
        cur.execute("""
            SELECT nit, COUNT(*) AS total
            FROM perfiles
            WHERE nit IS NOT NULL
            GROUP BY nit
        """)
        mapa_perfiles = {
            str(r['nit']).strip(): int(r['total'] or 0)
            for r in (cur.fetchall() or [])
            if r.get('nit') is not None
        }

        tipos_catalogo = [
            'general',
            'transporte_carga',
            'ventas_distribucion',
            'cria_beneficio_aves_corral'
        ]

        empresas = []
        clientes = []

        for row in data_empresas:
            id_val = row.get('id')
            nit_val = row.get('nit')
            nom_val = row.get('nombre_comercial') or ''
            tipo_val = str(row.get('tipo_empresa') or 'general').strip()
            modulos_str = row.get('modulos')
            sub_raw = row.get('submodulos_activos')

            nit_str = str(nit_val).strip() if nit_val is not None else ''
            es_protegida = (nit_str == '901811727' or 'webmaster' in tipo_val.lower())

            if tipo_val and 'webmaster' not in tipo_val.lower() and tipo_val not in tipos_catalogo:
                tipos_catalogo.append(tipo_val)

            mods_raw = [m.strip() for m in str(modulos_str).split(',') if m.strip()] if modulos_str else []
            submodulos_lista = parsear_json_lista(sub_raw)

            paquetes_activos, mods_norm, sub_unificados, servicios_indep = _resolver_paquetes_y_modulos_empresa(
                mods_raw=mods_raw,
                submodulos_lista=submodulos_lista,
                matriz_activa=matriz_activa,
                es_super_tenant=es_protegida
            )

            empresas.append({
                'id': id_val,
                'nit': nit_str,
                'nombre_comercial': nom_val,
                'tipo_empresa': tipo_val,
                'paquetes_activos': paquetes_activos,
                'modulos_activos': mods_norm,
                'submodulos_activos': sub_unificados,
                'servicios_independientes': servicios_indep,
                'total_usuarios': mapa_usuarios.get(nit_str, 0),
                'total_perfiles': mapa_perfiles.get(nit_str, 0),
                'es_protegida': es_protegida
            })
            clientes.append({
                'nit': nit_str,
                'nombre_comercial': nom_val
            })

        return empresas, clientes, tipos_catalogo, matriz_activa
    finally:
        if cur:
            cur.close()


def _aplicar_headers_no_cache(resp):
    """Emite cabeceras HTTP anti-caché estrictas para vistas administrativas en vivo (Ley 5)."""
    resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
    resp.headers['Pragma'] = 'no-cache'
    resp.headers['Expires'] = '0'
    return resp


# ==============================================================================
# ENRUTADORES DE SUBMÓDULOS CORPORATIVOS (VISTAS CON VARIABLES SIMÉTRICAS LEY 6)
# ==============================================================================
@bp_main.route('/901811727.html')
@login_required_custom
def panel_webmaster():
    """
    Ruta de compatibilidad legacy: redirige dinámicamente al Super-Hub Gerencial
    para sesiones corporativas o al panel principal del inquilino sin generar bucles.
    """
    if not _es_inquilino_corporativo():
        return redirect(url_for('panel_principal'))
    return redirect('/hub_gerencia_baquia.html')


@bp_main.route('/901811727_admin.html')
@login_required_custom
def panel_admin():
    """Renderiza el submódulo de Administración Maestra (CRUD Multi-Tenant Dinámico por Paquetes)."""
    roles_validos = {'webmaster_admin', 'webmaster_baqone'}
    if not _validar_acceso_submodulo(roles_validos):
        flash("No tienes permisos suficientes para acceder al módulo de Administración.", "warning")
        return redirect('/hub_gerencia_baquia.html' if _es_inquilino_corporativo() else url_for('panel_principal'))

    form = RegistroUsuarioForm()
    empresas, clientes, tipos_empresa, matriz_activa = _obtener_datos_base()
    nombre_usuario = session.get('nombre', 'Administrador')
    empresa_sesion = session.get('empresa', 'Baquía-ems SAS')
    nit_sesion = str(session.get('empresa_id') or session.get('nit') or '901811727')

    resp = make_response(render_template(
        '901811727_admin.html',
        usuario=nombre_usuario,
        nombre=nombre_usuario,
        empresa=empresa_sesion,
        nit=nit_sesion,
        form=form,
        empresas=empresas,
        clientes=clientes,
        tipos_empresa=tipos_empresa,
        matriz_maestra=matriz_activa
    ))
    return _aplicar_headers_no_cache(resp)


@bp_main.route('/901811727_energia.html')
@login_required_custom
def panel_energia():
    """Renderiza el submódulo de Gestión Energética (GLP, URE y Auditorías)."""
    roles_validos = {'webmaster_energia', 'webmaster_gestionenergetica', 'webmaster_operaciones'}
    if not _validar_acceso_submodulo(roles_validos):
        flash("No tienes permisos suficientes para acceder al módulo de Gestión Energética.", "warning")
        return redirect('/hub_gerencia_baquia.html' if _es_inquilino_corporativo() else url_for('panel_principal'))

    empresas, clientes, _, _ = _obtener_datos_base()
    nombre_usuario = session.get('nombre', 'Gestor Energético')
    empresa_sesion = session.get('empresa', 'Baquía-ems SAS')
    nit_sesion = str(session.get('empresa_id') or session.get('nit') or '901811727')

    resp = make_response(render_template(
        '901811727_energia.html',
        usuario=nombre_usuario,
        nombre=nombre_usuario,
        empresa=empresa_sesion,
        nit=nit_sesion,
        empresas=empresas,
        clientes=clientes
    ))
    return _aplicar_headers_no_cache(resp)


@bp_main.route('/901811727_audit.html')
@login_required_custom
def panel_audit():
    """Renderiza el submódulo de Auditoría de Sistema (Health Check, Audit.log y Unificador IA)."""
    roles_validos = {'webmaster_audit', 'webmaster_baqone', 'webmaster_soporte'}
    if not _validar_acceso_submodulo(roles_validos):
        flash("No tienes permisos suficientes para acceder al módulo de Auditoría.", "warning")
        return redirect('/hub_gerencia_baquia.html' if _es_inquilino_corporativo() else url_for('panel_principal'))

    empresas, _, _, _ = _obtener_datos_base()
    nombre_usuario = session.get('nombre', 'Auditor de Sistema')
    empresa_sesion = session.get('empresa', 'Baquía-ems SAS')
    nit_sesion = str(session.get('empresa_id') or session.get('nit') or '901811727')

    resp = make_response(render_template(
        '901811727_audit.html',
        usuario=nombre_usuario,
        nombre=nombre_usuario,
        empresa=empresa_sesion,
        nit=nit_sesion,
        empresas=empresas
    ))
    return _aplicar_headers_no_cache(resp)