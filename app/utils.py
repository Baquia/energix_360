# MÓDULO: UNIVERSAL | SUBMÓDULO: UTILIDADES | CONDICIÓN: OBLIGATORIO | TIPO: 1
# app/utils.py
from flask import (
    session,
    flash,
    redirect,
    url_for,
    current_app,
    request,
    jsonify,
    has_app_context
)
from functools import wraps
from app import mysql
from datetime import datetime, timedelta, timezone
from dateutil.relativedelta import relativedelta
import os
import time
import json
import smtplib
from email.mime.text import MIMEText
from email.utils import make_msgid, formatdate


# ==============================================================================
# HELPERS DINÁMICOS DE MATRIZ_MAESTRA, PAQUETES PLUG & PLAY Y PERMISOS (LEY 2)
# ==============================================================================
def parsear_json_lista(valor):
    """
    Convierte de forma segura una cadena JSON, lista, tupla o conjunto
    en una lista limpia de cadenas no vacías.
    """
    if not valor:
        return []
    if isinstance(valor, str):
        texto = valor.strip()
        if not texto:
            return []
        try:
            parsed = json.loads(texto)
            if isinstance(parsed, list):
                return [str(x).strip() for x in parsed if str(x).strip()]
        except Exception:
            return [s.strip() for s in texto.split(',') if s.strip()]
        return []
    if isinstance(valor, (list, tuple, set)):
        return [str(x).strip() for x in valor if str(x).strip()]
    return []


def obtener_matriz_maestra_activa(refrescar=False):
    """
    Obtiene el catálogo dinámico de paquetes SaaS y Servicios de Gestión Energética
    desde current_app.config['MATRIZ_MAESTRA'] cumpliendo estrictamente la Ley 2
    (Cero Globales). Si se solicita refresco explícito o aún no está inicializada,
    dispara el autodescubrimiento dinámico sobre disco.
    """
    if not has_app_context():
        return {}

    matriz = current_app.config.get('MATRIZ_MAESTRA')
    if refrescar or not isinstance(matriz, dict) or not matriz:
        try:
            from app import sincronizar_matriz_maestra_dinamica
            matriz = sincronizar_matriz_maestra_dinamica(
                current_app._get_current_object(),
                registrar_blueprints=False
            )
        except Exception as e:
            print(f"[utils.obtener_matriz_maestra_activa] Aviso sincronizando matriz: {e}")
            matriz = current_app.config.get('MATRIZ_MAESTRA') or {}
    return matriz


def _firma_estructura_matriz(matriz):
    """
    Calcula una firma inmutable liviana de la estructura actual de MATRIZ_MAESTRA
    para invalidar automáticamente cachés derivados en current_app.config cuando
    aparecen nuevos paquetes, categorías, columnas URE, controladores o perfiles.
    """
    firma = []
    for k_pkg in sorted(matriz.keys()):
        cfg = matriz.get(k_pkg) or {}
        cat = str(cfg.get('categoria') or 'SAAS')
        col_ure = str(cfg.get('columna_ure') or '')
        ctrls = tuple(
            str(c.get('clave') or '')
            for c in cfg.get('controladores_hub', [])
            if isinstance(c, dict)
        )
        perfs = tuple(
            str(p.get('perfil') or '')
            for p in cfg.get('perfiles', [])
            if isinstance(p, dict)
        )
        aliases = tuple(str(a or '') for a in cfg.get('aliases_paquete', []))
        firma.append((k_pkg, cat, col_ure, ctrls, perfs, aliases))
    return tuple(firma)


def normalizar_clave_paquete(valor):
    """
    Resuelve dinámicamente cualquier código o alias de paquete/módulo hacia su llave
    canónica en MATRIZ_MAESTRA (ej. 'FLOTA-CARGA', 'WMS', 'MANTENIMIENTO', 'URE-GLP'
    o cualquier nuevo paquete autodescubierto). Retorna '' si corresponde a módulos
    fuera de paquetes (como 'carga'/Báscula Avícola independiente).
    """
    texto = str(valor or '').strip()
    if not texto:
        return ''

    matriz = obtener_matriz_maestra_activa()
    if not matriz:
        return ''

    val_up = texto.upper()
    val_low = texto.lower()

    if val_up in matriz:
        return val_up

    for clave_pkg, cfg_pkg in matriz.items():
        clave_canon = str(clave_pkg).strip().upper()
        aliases_pkg = [str(a).strip().lower() for a in cfg_pkg.get('aliases_paquete', []) if str(a or '').strip()]
        submods_pkg = [str(s).strip().lower() for s in cfg_pkg.get('submodulos_incluidos', []) if str(s or '').strip()]
        col_ure = str(cfg_pkg.get('columna_ure') or '').strip().lower()
        variantes_directas = {
            clave_canon.lower(),
            clave_canon.lower().replace('-', '_'),
            clave_canon.lower().replace('_', '-')
        }
        if col_ure:
            variantes_directas.add(col_ure)
        if val_low in variantes_directas or val_low in aliases_pkg or val_low in submods_pkg:
            return clave_canon

    return ''


def obtener_categoria_paquete(clave_paquete, matriz=None):
    """
    Retorna la división de negocio ('SAAS' o 'SERVICIO_ENERGETICO') de un paquete
    registrado en MATRIZ_MAESTRA, o '' si la clave no pertenece a ningún paquete.
    """
    catalogo = matriz if isinstance(matriz, dict) else obtener_matriz_maestra_activa()
    if not catalogo:
        return ''

    pkg_canon = normalizar_clave_paquete(clave_paquete) if has_app_context() else str(clave_paquete or '').strip().upper()
    if not pkg_canon or pkg_canon not in catalogo:
        return ''

    cat = str(catalogo[pkg_canon].get('categoria') or '').strip().upper()
    if cat == 'SERVICIO_ENERGETICO' or pkg_canon.startswith('URE-'):
        return 'SERVICIO_ENERGETICO'
    return 'SAAS'


def clasificar_paquetes_por_categoria(paquetes_lista, matriz=None):
    """
    Separa una colección de paquetes activos en sus dos líneas de negocio:
      - 'saas': Paquetes de la división Software SaaS BQA-ONE.
      - 'energeticos': Paquetes de Servicios de Gestión Energética Baquía-EMS SAS.
    """
    catalogo = matriz if isinstance(matriz, dict) else obtener_matriz_maestra_activa()
    paquetes_saas = []
    paquetes_energeticos = []

    for item in parsear_json_lista(paquetes_lista):
        pkg = normalizar_clave_paquete(item) if has_app_context() else str(item or '').strip().upper()
        if not pkg or (catalogo and pkg not in catalogo):
            continue
        cat = obtener_categoria_paquete(pkg, matriz=catalogo)
        if cat == 'SERVICIO_ENERGETICO':
            if pkg not in paquetes_energeticos:
                paquetes_energeticos.append(pkg)
        else:
            if pkg not in paquetes_saas:
                paquetes_saas.append(pkg)

    return {
        'saas': paquetes_saas,
        'energeticos': paquetes_energeticos
    }


def obtener_columnas_ure_paquetes(paquetes_activos, matriz=None):
    """
    Construye dinámicamente el mapa {columna_ure: 1|0} para sincronizar la tabla
    `empresas` según los paquetes de categoría 'SERVICIO_ENERGETICO' registrados
    actualmente en MATRIZ_MAESTRA (ej. {'URE_GLP': 1} cuando 'URE-GLP' está activo).
    Solo toca columnas URE asociadas a paquetes realmente desarrollados en MATRIZ_MAESTRA.
    """
    catalogo = matriz if isinstance(matriz, dict) else obtener_matriz_maestra_activa()
    columnas_validas = {'URE_GLP', 'URE_COMBUSTIBLE', 'URE_ELECTRICIDAD', 'URE_CARBON', 'URE_SOLAR'}
    activos_set = {
        normalizar_clave_paquete(p) or str(p).strip().upper()
        for p in parsear_json_lista(paquetes_activos)
        if str(p or '').strip()
    }

    mapa_columnas = {}
    for clave_pkg, cfg_pkg in (catalogo or {}).items():
        col_ure = str(cfg_pkg.get('columna_ure') or '').strip().upper()
        if col_ure in columnas_validas:
            clave_up = str(clave_pkg).strip().upper()
            mapa_columnas[col_ure] = 1 if clave_up in activos_set else 0

    return mapa_columnas


def extraer_paquetes_activos_lista(valores):
    """
    Dada una colección de módulos/submódulos almacenados en BD o sesión,
    extrae en orden y sin duplicados las claves canónicas de paquetes vigentes
    en MATRIZ_MAESTRA.
    """
    paquetes = []
    for item in parsear_json_lista(valores):
        pkg = normalizar_clave_paquete(item)
        if pkg and pkg not in paquetes:
            paquetes.append(pkg)
    return paquetes


def normalizar_clave_controlador(clave):
    """
    Normaliza nombres de perfiles/tarjetas CONTROLADOR (incluyendo alias históricos
    como supervisor_gas / controlador_gas -> controlador_glp, y cualquier controlador
    de nuevos paquetes en MATRIZ_MAESTRA) hacia su llave canónica del Hub de Operaciones.
    Almacena el índice derivado en current_app.config (Ley 2).
    """
    limpia = str(clave or '').strip().lower()
    if not limpia:
        return ''

    mapa_base = {
        'controlador_flotacarga': 'controlador_flotacarga',
        'gestor_flotacarga': 'controlador_flotacarga',
        'controlador_transportecarga': 'controlador_flotacarga',
        'controlador_flota': 'controlador_flotacarga',
        'controlador_mantenimiento_flota': 'controlador_mantenimiento_flota',
        'controlador_mantenimiento_flotacarga': 'controlador_mantenimiento_flota',
        'mantenimiento_flotacarga': 'controlador_mantenimiento_flota',
        'mantenimiento_flota': 'controlador_mantenimiento_flota',
        'controlador_pesv': 'controlador_pesv',
        'pesv': 'controlador_pesv',
        'controlador_bodegas': 'controlador_bodegas',
        'controlador_logistica': 'controlador_bodegas',
        'controlador_mantenimiento': 'controlador_mantenimiento',
        'webmaster_controlador_mantenimiento': 'controlador_mantenimiento',
        'controlador_glp': 'controlador_glp',
        'supervisor_gas': 'controlador_glp',
        'controlador_gas': 'controlador_glp'
    }

    if not has_app_context():
        return mapa_base.get(limpia, limpia)

    matriz = obtener_matriz_maestra_activa()
    firma_actual = _firma_estructura_matriz(matriz)
    cache_actual = current_app.config.get('BQA_CACHE_ALIAS_CONTROLADORES')

    if not isinstance(cache_actual, dict) or cache_actual.get('firma') != firma_actual:
        mapa_dinamico = dict(mapa_base)
        for _, cfg_pkg in matriz.items():
            for ctrl in cfg_pkg.get('controladores_hub', []):
                if not isinstance(ctrl, dict) or not ctrl.get('clave'):
                    continue
                c_canon = str(ctrl['clave']).strip().lower()
                mapa_dinamico[c_canon] = c_canon
                for alias in ctrl.get('aliases', []):
                    alias_low = str(alias or '').strip().lower()
                    if alias_low:
                        mapa_dinamico[alias_low] = c_canon

        current_app.config['BQA_MAPA_ALIAS_CONTROLADORES'] = mapa_dinamico
        current_app.config['BQA_CACHE_ALIAS_CONTROLADORES'] = {
            'firma': firma_actual,
            'mapa': mapa_dinamico
        }
    else:
        mapa_dinamico = cache_actual.get('mapa', mapa_base)

    return mapa_dinamico.get(limpia, limpia)


def resolver_descriptor_perfil_matriz(nombre_perfil):
    """
    Busca dinámicamente un perfil (o cualquiera de sus aliases declarados) dentro
    de todos los paquetes de MATRIZ_MAESTRA y retorna su descriptor normalizado
    (incluyendo paquete, categoria, archivo, ruta_directa, endpoint_directo y accion_enrutamiento).
    Retorna None si el perfil no pertenece a ningún paquete de MATRIZ_MAESTRA.
    """
    perf_low = str(nombre_perfil or '').strip().lower()
    if not perf_low:
        return None

    matriz = obtener_matriz_maestra_activa()
    if not matriz:
        return None

    for clave_pkg, cfg_pkg in matriz.items():
        for p_info in cfg_pkg.get('perfiles', []):
            if not isinstance(p_info, dict) or not p_info.get('perfil'):
                continue
            p_canon = str(p_info['perfil']).strip().lower()
            aliases = [str(a).strip().lower() for a in p_info.get('aliases', []) if str(a or '').strip()]
            if perf_low == p_canon or perf_low in aliases:
                descriptor = dict(p_info)
                descriptor['perfil_canonico'] = p_canon
                descriptor['paquete'] = str(p_info.get('paquete') or clave_pkg).strip().upper()
                descriptor['categoria'] = str(
                    p_info.get('categoria') or cfg_pkg.get('categoria') or 'SAAS'
                ).strip().upper()
                return descriptor

    return None


def normalizar_nombre_perfil(nombre_perfil):
    """
    Convierte cualquier alias de perfil operativo/controlador hacia su nombre
    canónico registrado en MATRIZ_MAESTRA (ej. supervisor_gas -> controlador_glp,
    operador_gas -> operador_glp). Si es un perfil transversal o independiente
    (ej. administrador_operaciones, admin_general, operador_bascula), lo conserva en minúsculas.
    """
    perf_low = str(nombre_perfil or '').strip().lower()
    if not perf_low:
        return ''
    descriptor = resolver_descriptor_perfil_matriz(perf_low)
    if descriptor and descriptor.get('perfil_canonico'):
        return descriptor['perfil_canonico']
    return perf_low


def obtener_controladores_paquetes(paquetes_activos=None):
    """
    Retorna la lista ordenada y sin duplicados de tarjetas controladoras del
    Hub de Operaciones correspondientes a los paquetes indicados (o todos los
    paquetes de MATRIZ_MAESTRA si paquetes_activos es None), incluyendo tanto
    paquetes SAAS como SERVICIO_ENERGETICO (URE-GLP).
    """
    matriz = obtener_matriz_maestra_activa()
    filtro_paquetes = None
    if paquetes_activos is not None:
        filtro_paquetes = {
            normalizar_clave_paquete(p) or str(p).strip().upper()
            for p in paquetes_activos
            if str(p or '').strip()
        }

    tarjetas = []
    vistas = set()
    for clave_pkg, cfg_pkg in matriz.items():
        clave_up = str(clave_pkg).strip().upper()
        if filtro_paquetes is not None and clave_up not in filtro_paquetes:
            continue
        cat_pkg = str(cfg_pkg.get('categoria') or 'SAAS').strip().upper()
        badge_pkg = str(cfg_pkg.get('badge_class') or 'bg-info text-dark').strip()
        chip_pkg = str(cfg_pkg.get('chip_class') or 'pkg-generic').strip()
        for ctrl in cfg_pkg.get('controladores_hub', []):
            if not isinstance(ctrl, dict) or not ctrl.get('clave'):
                continue
            c_canon = normalizar_clave_controlador(ctrl['clave'])
            if c_canon in vistas:
                continue
            vistas.add(c_canon)
            item_ctrl = dict(ctrl)
            item_ctrl['clave'] = c_canon
            item_ctrl['paquete'] = str(ctrl.get('paquete') or clave_up).strip().upper()
            item_ctrl['categoria'] = str(ctrl.get('categoria') or cat_pkg).strip().upper()
            item_ctrl['badge_class'] = str(ctrl.get('badge_class') or badge_pkg).strip()
            item_ctrl['chip_class'] = str(ctrl.get('chip_class') or chip_pkg).strip()
            tarjetas.append(item_ctrl)
    return tarjetas


def obtener_modulos_habilitados_usuario_sesion():
    """
    Retorna la lista normalizada de tarjetas CONTROLADOR habilitadas
    para el usuario actual (usuarios.modulos_habilitados_usuario en sesión).
    """
    raw_list = parsear_json_lista(session.get('modulos_habilitados_usuario', []))
    normalizados = []
    for item in raw_list:
        canon = normalizar_clave_controlador(item)
        if canon and canon not in normalizados:
            normalizados.append(canon)
    return normalizados


def admin_operaciones_tiene_controlador(controladores_requeridos):
    """
    Verifica si el usuario en sesión tiene perfil 'administrador_operaciones'
    y cuenta con permiso granular explícito para alguno de los controladores indicados.
    """
    perfil = str(session.get('nombre_perfil', session.get('perfil', ''))).strip().lower()
    if perfil != 'administrador_operaciones':
        return False

    if isinstance(controladores_requeridos, str):
        requeridos = [controladores_requeridos]
    else:
        requeridos = list(controladores_requeridos or [])

    requeridos_canon = {normalizar_clave_controlador(c) for c in requeridos if c}
    habilitados_usr = set(obtener_modulos_habilitados_usuario_sesion())
    return bool(requeridos_canon.intersection(habilitados_usr))


def obtener_capacidades_empresa_sesion():
    """
    Consolida dinámicamente los paquetes (SaaS y Servicios de Gestión Energética)
    y submódulos activos de la empresa en sesión cruzando contra MATRIZ_MAESTRA,
    reconociendo también la bandera `session['ure_glp']` sincronizada desde `empresas.URE_GLP`.
    """
    modulos_raw = parsear_json_lista(session.get('modulos_activos', []))
    submodulos_raw = parsear_json_lista(session.get('submodulos_activos', []))
    paquetes_raw = parsear_json_lista(session.get('paquetes_activos', []))

    semillas = list(modulos_raw) + list(submodulos_raw) + list(paquetes_raw)
    if session.get('ure_glp') in (1, True, '1', 'true', 'True'):
        semillas.append('URE-GLP')

    matriz = obtener_matriz_maestra_activa()
    activos = set()

    for item in semillas:
        limpio = str(item or '').strip()
        if not limpio:
            continue

        activos.add(limpio)
        activos.add(limpio.lower())

        pkg_canon = normalizar_clave_paquete(limpio)
        if pkg_canon and pkg_canon in matriz:
            cfg_pkg = matriz[pkg_canon]
            activos.add(pkg_canon)
            activos.add(pkg_canon.lower())
            for al in cfg_pkg.get('aliases_paquete', []):
                al_str = str(al or '').strip()
                if al_str:
                    activos.add(al_str)
                    activos.add(al_str.lower())
            for sub in cfg_pkg.get('submodulos_incluidos', []):
                sub_str = str(sub or '').strip()
                if sub_str:
                    activos.add(sub_str)
                    activos.add(sub_str.lower())

    return activos


def empresa_tiene_paquete_activo(clave_paquete_o_submodulo):
    """
    Valida si la empresa en sesión tiene activo cualquier paquete de MATRIZ_MAESTRA
    (SAAS o SERVICIO_ENERGETICO como URE-GLP) o submódulo solicitado, respetando el
    bypass corporativo de 901811727.
    """
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
    tipo_empresa = str(session.get('tipo_empresa') or '').strip().lower()
    if empresa_id == '901811727' or 'webmaster' in tipo_empresa:
        return True

    objetivo = str(clave_paquete_o_submodulo or '').strip()
    if not objetivo:
        return False

    capacidades = obtener_capacidades_empresa_sesion()
    if (objetivo in capacidades) or (objetivo.upper() in capacidades) or (objetivo.lower() in capacidades):
        return True

    pkg_obj = normalizar_clave_paquete(objetivo)
    if pkg_obj:
        return (pkg_obj in capacidades) or (pkg_obj.lower() in capacidades)

    return False


def empresa_sesion_es_energetica():
    """
    Determina si la empresa autenticada en sesión es cliente del servicio de
    Gestión Energética de Baquía-EMS SAS (URE-GLP u otro paquete SERVICIO_ENERGETICO).
    """
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
    if empresa_id == '901811727':
        return True
    if session.get('ure_glp') in (1, True, '1', 'true', 'True'):
        return True
    if empresa_tiene_paquete_activo('URE-GLP'):
        return True

    matriz = obtener_matriz_maestra_activa()
    for clave_pkg, cfg_pkg in matriz.items():
        if str(cfg_pkg.get('categoria') or '').strip().upper() == 'SERVICIO_ENERGETICO':
            if empresa_tiene_paquete_activo(clave_pkg):
                return True
    return False


# ==============================================================================
# MIDDLEWARES TRANSVERSALES DE SESIÓN Y AUTORIZACIÓN PLUG & PLAY
# ==============================================================================
def obtener_perfiles_multi_sesion():
    """
    Construye el conjunto de perfiles autorizados para sesión simultánea,
    combinando los perfiles normativos base con cualquier perfil que declare
    'multi_sesion': True en MATRIZ_MAESTRA (incluyendo controlador_bodegas,
    controlador_glp / supervisor_gas y controlador_flotacarga).
    En WMS, Operador y Verificador mantienen sesión única estricta por dispositivo.
    """
    permitidos = {
        'controlador_bodegas',
        'controlador_logistica',
        'webmaster_admin',
        'controlador_glp',
        'supervisor_gas',
        'controlador_gas',
        'controlador_flotacarga',
        'gestor_flotacarga'
    }
    matriz = obtener_matriz_maestra_activa()
    for _, cfg_pkg in matriz.items():
        for p_info in cfg_pkg.get('perfiles', []):
            if isinstance(p_info, dict) and p_info.get('multi_sesion'):
                p_nom = str(p_info.get('perfil') or '').strip().lower()
                if p_nom:
                    permitidos.add(p_nom)
                for al in p_info.get('aliases', []):
                    al_low = str(al or '').strip().lower()
                    if al_low:
                        permitidos.add(al_low)

    # Gobernanza estricta WMS: Controlador con sesión simultánea; Operador y Verificador en sesión única
    permitidos.update({'controlador_bodegas', 'controlador_logistica'})
    permitidos.difference_update({
        'operador_bodegas',
        'operador_logistica',
        'verificador_bodegas',
        'verificador_logistica',
        'verificador'
    })
    return permitidos


def login_required_custom(f):
    @wraps(f)
    def decorated_function(*args, **kwargs):
        es_peticion_json = bool(
            request.path.startswith('/api/')
            or '/api/' in request.path
            or request.is_json
            or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
        )

        if 'usuario_id' not in session:
            if es_peticion_json:
                return jsonify(success=False, message="Sesión expirada o no autenticada."), 401
            flash('Debe iniciar sesión para acceder a esta página.', 'warning')
            return redirect(url_for('index'))

        # --- LÓGICA DE CADUCIDAD DIARIA (4:00 A.M. HORA COLOMBIA) ---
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
        # -----------------------------------------------------------

        # --- LÓGICA DE CONTROL DE SESIONES ÚNICAS (SOLO PERFILES ACTIVOS) ---
        perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()
        perfiles_multi_sesion = obtener_perfiles_multi_sesion()

        if perfil not in perfiles_multi_sesion:
            token_sesion_actual = session.get('token_sesion')
            usuario_id = session.get('usuario_id')
            empresa_id = session.get('empresa_id')

            if token_sesion_actual and usuario_id and empresa_id:
                cur = None
                try:
                    mysql.connection.commit()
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
        # --------------------------------------------------------------------

        return f(*args, **kwargs)
    return decorated_function


def submodulo_required(submodulo_nombre):
    """
    Decorador de autorización Plug & Play para verificar si la empresa
    posee activo el paquete o submódulo requerido en su sesión.
    """
    def decorator(f):
        @wraps(f)
        def decorated_function(*args, **kwargs):
            if not empresa_tiene_paquete_activo(submodulo_nombre):
                if request.is_json or request.headers.get('X-Requested-With') == 'XMLHttpRequest':
                    return jsonify({
                        'success': False,
                        'status': 'error',
                        'message': f'Acceso denegado: Su empresa no tiene habilitado el módulo/paquete {submodulo_nombre}.'
                    }), 403
                flash(f'Acceso denegado: Su empresa no tiene habilitado el submódulo de {submodulo_nombre}.', 'danger')
                return redirect(url_for('panel_principal'))
            return f(*args, **kwargs)
        return decorated_function
    return decorator


# ==============================================================================
# AUDITORÍA GLOBAL ATÓMICA LEY 8 Y BITÁCORA TRANSVERSAL
# ==============================================================================
def _sanitizar_payload_auditoria(datos):
    """
    Limpia contraseñas y omite cadenas Base64 pesadas antes de serializar
    en registro_operaciones_bqa_one.datos (Ley 8).
    """
    claves_sensibles = {'password', 'usuario_password', 'pwd', 'clave', 'nueva_password'}
    if hasattr(datos, 'to_dict'):
        bruto = datos.to_dict(flat=False)
        limpio = {k: (v[0] if isinstance(v, list) and len(v) == 1 else v) for k, v in bruto.items()}
    elif isinstance(datos, dict):
        limpio = dict(datos)
    else:
        limpio = {'raw': str(datos)}

    resultado = {}
    for k, v in limpio.items():
        k_str = str(k)
        if k_str.lower() in claves_sensibles or 'password' in k_str.lower():
            resultado[k_str] = '***PROTEGIDO***'
        elif isinstance(v, str) and (v.startswith('data:image/') or len(v) > 4096):
            resultado[k_str] = f'[CONTENIDO_OMITIDO_{len(v)}_CHARS]'
        else:
            resultado[k_str] = v
    return resultado


def registrar_operacion_ley8(
    cur,
    accion,
    datos,
    backend_emisor,
    backend,
    empresa_override=None,
    empresa_id_override=None,
    usuario_override=None,
    cedula_override=None
):
    """
    Inserta atómicamente en `registro_operaciones_bqa_one` dentro de la misma
    transacción activa del cursor `cur`, cumpliendo el esquema estricto de la Ley 8.
    """
    datos_limpios = _sanitizar_payload_auditoria(datos)
    datos_limpios['accion'] = accion
    payload_json = json.dumps(datos_limpios, ensure_ascii=False, default=str)

    emp_id = str(
        empresa_id_override
        or session.get('empresa_id')
        or session.get('nit')
        or datos_limpios.get('nit')
        or datos_limpios.get('empresa_id')
        or '0'
    ).strip()
    if not emp_id or emp_id == 'N/A':
        emp_id = '0'

    emp_nom = str(
        empresa_override
        or session.get('empresa')
        or datos_limpios.get('nombre_comercial')
        or datos_limpios.get('empresa')
        or ''
    ).strip()

    if not emp_nom and emp_id and emp_id != '0':
        cur.execute("SELECT nombre_comercial FROM empresas WHERE nit = %s LIMIT 1", (emp_id,))
        row_e = cur.fetchone()
        if row_e:
            emp_nom = str(
                row_e.get('nombre_comercial') if isinstance(row_e, dict) else row_e[0]
            ).strip()
    if not emp_nom:
        emp_nom = 'Sistema'

    usr_nom = str(
        usuario_override
        or session.get('nombre')
        or datos_limpios.get('usuario_nombre')
        or ''
    ).strip()
    ced_usr = str(
        cedula_override
        or session.get('cedula')
        or datos_limpios.get('usuario_cedula')
        or ''
    ).strip()

    if (not ced_usr or ced_usr == 'N/A' or not usr_nom) and session.get('usuario_id') and session.get('empresa_id'):
        cur.execute(
            "SELECT cedula, nombre FROM usuarios WHERE id = %s AND empresa_id = %s LIMIT 1",
            (session.get('usuario_id'), session.get('empresa_id'))
        )
        row_u = cur.fetchone()
        if row_u:
            if isinstance(row_u, dict):
                if not ced_usr or ced_usr == 'N/A':
                    ced_usr = str(row_u.get('cedula') or '').strip()
                if not usr_nom:
                    usr_nom = str(row_u.get('nombre') or '').strip()
            else:
                if not ced_usr or ced_usr == 'N/A':
                    ced_usr = str(row_u[0] or '').strip()
                if not usr_nom and len(row_u) > 1:
                    usr_nom = str(row_u[1] or '').strip()

    if not usr_nom:
        usr_nom = 'Sistema'
    if not ced_usr:
        ced_usr = 'N/A'

    cur.execute("""
        INSERT INTO registro_operaciones_bqa_one
        (empresa, empresa_id, backend_emisor, backend, datos, usuario, cedula)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
    """, (
        emp_nom,
        emp_id,
        str(backend_emisor or 'app/utils.py'),
        str(backend or 'utils'),
        payload_json,
        usr_nom,
        ced_usr
    ))


def registrar_auditoria(empresa_id, empresa_nombre, modulo, usuario, accion, detalle, nivel='INFO'):
    """
    Mecanismo modular y centralizado.
    Registra un evento transaccional en la tabla audit_log para trazabilidad estricta.
    """
    for intento in range(3):
        cur = None
        try:
            if not mysql or not mysql.connection:
                print("⚠️ Auditoría: No hay conexión a BD disponible.")
                return

            cur = mysql.connection.cursor()
            cur.execute("""
                INSERT INTO audit_log (empresa_id, empresa_nombre, modulo, usuario, accion, detalle, nivel)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
            """, (empresa_id, empresa_nombre, modulo, usuario, accion, detalle, nivel))

            mysql.connection.commit()
            cur.close()
            return
        except Exception as e:
            if cur:
                try:
                    mysql.connection.rollback()
                    cur.close()
                except Exception:
                    pass
            if ("deadlock" in str(e).lower() or "lock wait timeout" in str(e).lower()) and intento < 2:
                time.sleep(0.25 * (intento + 1))
                continue
            print(f"⛔ Error crítico guardando auditoría: {e}")
            return


# ==============================================================================
# VALIDACIÓN DE APTITUD OPERATIVA DOCUMENTAL Y ALERTAS PESV
# ==============================================================================
def validar_aptitud_operativa(conductor, vehiculo):
    """
    Motor de cálculo para validar la aptitud operativa documental y PESV.
    Retorna un diccionario con 'apto' (boolean), 'bloqueos' (list de dicts) y 'alertas' (list).
    """
    resultado = {
        "apto": True,
        "bloqueos": [],
        "alertas": []
    }

    hoy = datetime.now().date()

    def parse_date(date_val):
        if not date_val:
            return None
        if isinstance(date_val, datetime):
            return date_val.date()
        if isinstance(date_val, str):
            try:
                return datetime.strptime(date_val, "%Y-%m-%d").date()
            except Exception:
                return None
        return date_val

    # Paso 1: Edades y Fechas
    fecha_nac = parse_date(conductor.get('fecha_nacimiento'))
    fecha_exp_lic = parse_date(conductor.get('fecha_expedicion_licencia'))

    if fecha_nac and fecha_exp_lic:
        edad_al_expedir = relativedelta(fecha_exp_lic, fecha_nac).years
    else:
        edad_al_expedir = 30
        resultado['alertas'].append("Datos de nacimiento o expedición de licencia incompletos.")

    # Paso 2: Validación Tarjeta Propiedad
    id_tarjeta = vehiculo.get('id_tarjeta_propiedad')
    if not id_tarjeta or str(id_tarjeta).strip() == "":
        resultado['bloqueos'].append({
            "clave": "tarjeta_propiedad",
            "tipo": "faltante",
            "mensaje": "Tarjeta de Propiedad no registrada o inválida."
        })

    # Paso 3: SOAT y Otros Seguros
    documentos = [
        ("SOAT", "vencimiento_soat", parse_date(vehiculo.get('vencimiento_soat'))),
        ("Tecnomecánica", "vencimiento_tecnomecanica", parse_date(vehiculo.get('vencimiento_tecnomecanica'))),
        ("Póliza RCE", "vencimiento_poliza_rce", parse_date(vehiculo.get('vencimiento_poliza_rce')))
    ]

    for nombre_doc, clave_tec, fecha_vence in documentos:
        if not fecha_vence:
            resultado['bloqueos'].append({
                "clave": clave_tec,
                "tipo": "faltante",
                "mensaje": f"{nombre_doc} no registrado en sistema."
            })
            continue
        dias_restantes = (fecha_vence - hoy).days
        if dias_restantes <= 0:
            resultado['bloqueos'].append({
                "clave": clave_tec,
                "tipo": "vencido",
                "mensaje": f"{nombre_doc} Vencido."
            })
        elif 0 < dias_restantes <= 8:
            resultado['alertas'].append(f"{nombre_doc} próximo a vencer en {dias_restantes} días.")

    # Paso 4: Licencia de Conducción
    categoria_licencia = str(conductor.get('categoria_licencia', '')).strip().capitalize()
    if fecha_exp_lic:
        if categoria_licencia == 'Particular':
            if edad_al_expedir < 60:
                fecha_teorica = fecha_exp_lic + relativedelta(years=10)
            elif 60 <= edad_al_expedir <= 79:
                fecha_teorica = fecha_exp_lic + relativedelta(years=5)
            else:
                fecha_teorica = fecha_exp_lic + relativedelta(years=1)
        elif categoria_licencia in ('Publico', 'Público'):
            if edad_al_expedir < 60:
                fecha_teorica = fecha_exp_lic + relativedelta(years=3)
            else:
                fecha_teorica = fecha_exp_lic + relativedelta(years=1)
        else:
            fecha_teorica = fecha_exp_lic + relativedelta(years=3)

        dias_restantes_lic = (fecha_teorica - hoy).days
        if dias_restantes_lic <= 0:
            resultado['bloqueos'].append({
                "clave": "licencia_conduccion",
                "tipo": "vencido",
                "mensaje": "Licencia de Conducción Vencida."
            })
        elif 0 < dias_restantes_lic <= 30:
            resultado['alertas'].append(f"Licencia de Conducción próxima a vencer en {dias_restantes_lic} días.")
    else:
        resultado['bloqueos'].append({
            "clave": "licencia_conduccion",
            "tipo": "faltante",
            "mensaje": "Fecha de expedición de licencia no registrada."
        })

    # Paso 5: Seguridad Social (Exclusivo para Conductores Terceros / Aliados)
    tipo_conductor = str(conductor.get('tipo_conductor', '')).strip().capitalize()
    if tipo_conductor == 'Tercero':
        venc_ss = parse_date(conductor.get('vencimiento_seguridad_social'))
        ultimo_pago_ss = parse_date(conductor.get('ultimo_pago_seguridad_social'))

        if venc_ss:
            dias_restantes_ss = (venc_ss - hoy).days
            if dias_restantes_ss <= 0:
                resultado['bloqueos'].append({
                    "clave": "seguridad_social",
                    "tipo": "vencido",
                    "mensaje": "Cobertura de Seguridad Social (EPS/ARL) suspendida."
                })
            elif 0 < dias_restantes_ss <= 5:
                resultado['alertas'].append(f"Seguridad Social requiere refrendación en {dias_restantes_ss} días.")
        elif ultimo_pago_ss:
            fecha_fin_cobertura = ultimo_pago_ss + timedelta(days=30)
            dias_restantes_ss = (fecha_fin_cobertura - hoy).days
            if dias_restantes_ss <= 0:
                resultado['bloqueos'].append({
                    "clave": "seguridad_social",
                    "tipo": "vencido",
                    "mensaje": "Cobertura de Seguridad Social (EPS/ARL) suspendida."
                })
            elif 0 < dias_restantes_ss <= 5:
                resultado['alertas'].append(f"Seguridad Social requiere refrendación en {dias_restantes_ss} días.")
        else:
            resultado['bloqueos'].append({
                "clave": "seguridad_social",
                "tipo": "faltante",
                "mensaje": "Último pago de Seguridad Social no registrado."
            })

    # Paso 6: Consolidación
    if len(resultado['bloqueos']) > 0:
        resultado['apto'] = False

    return resultado


def enviar_alerta_novedad_tercero(empresa_id, empresa_nombre, placa, conductor_nombre, novedades_lista):
    """
    Envía notificación corporativa a los controladores ante bloqueos de terceros.
    """
    try:
        if not mysql or not mysql.connection:
            return False

        cur = mysql.connection.cursor()
        cur.execute("""
            SELECT email FROM usuarios
            WHERE empresa_id = %s
            AND perfil IN (
                'controlador_flotacarga',
                'gestor_flotacarga',
                'controlador_bodegas',
                'controlador_pesv',
                'administrador_operaciones'
            )
            AND email IS NOT NULL AND email != ''
        """, (empresa_id,))

        destinatarios_db = cur.fetchall()
        cur.close()

        destinatarios = []
        for d in destinatarios_db:
            email = d.get('email') if isinstance(d, dict) else d[0]
            if email and email not in destinatarios:
                destinatarios.append(email)

        if not destinatarios:
            return False

        email_user = os.environ.get("EMAIL_USER")
        email_pass = os.environ.get("EMAIL_PASS")
        email_host = os.environ.get("EMAIL_HOST", "smtp.gmail.com")
        try:
            email_port = int(os.environ.get("EMAIL_PORT", "587"))
        except Exception:
            email_port = 587
        email_from = os.environ.get("EMAIL_FROM", email_user)

        if not email_user or not email_pass:
            return False

        items_html = ""
        for nov in novedades_lista:
            mensaje_novedad = nov.get('mensaje', str(nov)) if isinstance(nov, dict) else str(nov)
            items_html += f"<li>{mensaje_novedad}</li>"

        cuerpo = f"""
        <!DOCTYPE html>
        <html>
        <head>
        <style>
            body {{ font-family: Arial, sans-serif; color: #333; line-height: 1.6; }}
            .container {{ max-width: 600px; margin: 20px auto; border: 1px solid #ddd; border-radius: 8px; overflow: hidden; }}
            .header {{ background-color: #015249; color: #ffffff; padding: 20px; text-align: center; }}
            .header h2 {{ margin: 0; font-size: 24px; }}
            .content {{ padding: 25px; }}
            .info-box {{ background-color: #f9fbfb; border-left: 4px solid #015249; padding: 15px; margin-bottom: 20px; }}
            .info-box p {{ margin: 5px 0; }}
            .novedades-box {{ background-color: #ffebee; border: 2px dashed #d9534f; padding: 15px; margin: 20px 0; border-radius: 6px; }}
            .novedades-title {{ font-size: 14px; color: #c62828; font-weight: bold; margin-bottom: 5px; }}
            .footer {{ background-color: #f4f4f4; color: #777; padding: 15px; text-align: center; font-size: 12px; }}
        </style>
        </head>
        <body>
            <div class="container">
                <div class="header">
                    <h2>Novedad de Ingreso: Tercero Bloqueado</h2>
                </div>
                <div class="content">
                    <p>Estimado equipo de control de <strong>{empresa_nombre}</strong>,</p>
                    <p>El Motor de Visión Operativa ha bloqueado el ingreso de un vehículo aliado debido a novedades críticas en sus documentos o aptitud operativa:</p>

                    <div class="info-box">
                        <p><strong>Vehículo (Placa):</strong> {placa}</p>
                        <p><strong>Conductor Asignado:</strong> {conductor_nombre}</p>
                        <p><strong>Fecha de Detección:</strong> {datetime.now().strftime('%Y-%m-%d %H:%M')}</p>
                    </div>

                    <div class="novedades-box">
                        <div class="novedades-title">CAUSALES DE DETENCIÓN INMEDIATA</div>
                        <ul>
                            {items_html}
                        </ul>
                    </div>

                    <p style="margin-top: 20px; font-size: 14px; color: #555;">
                        <em>El conductor no podrá continuar con el preoperacional hasta que los soportes físicos o digitales sean refrendados en la plataforma.</em>
                    </p>
                </div>
                <div class="footer">
                    <p>Este es un mensaje automático generado por el sistema <strong>BQA-ONE / Energix360</strong>.</p>
                    <p>No responda a este correo.</p>
                </div>
            </div>
        </body>
        </html>
        """

        msg = MIMEText(cuerpo, "html", "utf-8")
        msg["Subject"] = f"🚨 Alerta Operativa (Tercero) - Placa: {placa} - {empresa_nombre}"
        msg["From"] = email_from
        msg["To"] = ", ".join(destinatarios)
        msg["Message-ID"] = make_msgid()
        msg["Date"] = formatdate(localtime=True)
        msg["Reply-To"] = email_from

        with smtplib.SMTP(email_host, email_port) as server:
            server.starttls()
            server.login(email_user, email_pass)
            server.sendmail(email_user, destinatarios, msg.as_string())

        return True

    except Exception as e:
        print(f"Error enviando alerta de tercero: {e}")
        return False


def notificar_pesv_soportes_pendientes(empresa_id, empresa_nombre, placa):
    """
    Despacha una notificación dedicada a la cola de trabajo del Controlador PESV
    cuando un conductor aliado sube refrendaciones documentales.
    """
    try:
        if not mysql or not mysql.connection:
            return False

        cur = mysql.connection.cursor()
        cur.execute("""
            SELECT email FROM usuarios
            WHERE empresa_id = %s
            AND perfil = 'controlador_pesv'
            AND email IS NOT NULL AND email != ''
        """, (empresa_id,))

        destinatarios_db = cur.fetchall()
        cur.close()

        destinatarios = []
        for d in destinatarios_db:
            email = d.get('email') if isinstance(d, dict) else d[0]
            if email and email not in destinatarios:
                destinatarios.append(email)

        if not destinatarios:
            return False

        email_user = os.environ.get("EMAIL_USER")
        email_pass = os.environ.get("EMAIL_PASS")
        email_host = os.environ.get("EMAIL_HOST", "smtp.gmail.com")
        try:
            email_port = int(os.environ.get("EMAIL_PORT", "587"))
        except Exception:
            email_port = 587
        email_from = os.environ.get("EMAIL_FROM", email_user)

        if not email_user or not email_pass:
            return False

        cuerpo = f"""
        <!DOCTYPE html>
        <html>
        <head>
        <style>
            body {{ font-family: Arial, sans-serif; color: #333; line-height: 1.6; }}
            .container {{ max-width: 600px; margin: 20px auto; border: 1px solid #ddd; border-radius: 8px; overflow: hidden; }}
            .header {{ background-color: #015249; color: #ffffff; padding: 20px; text-align: center; }}
            .header h2 {{ margin: 0; font-size: 24px; }}
            .content {{ padding: 25px; }}
            .info-box {{ background-color: #f9fbfb; border-left: 4px solid #015249; padding: 15px; margin-bottom: 20px; }}
            .info-box p {{ margin: 5px 0; }}
            .footer {{ background-color: #f4f4f4; color: #777; padding: 15px; text-align: center; font-size: 12px; }}
            .btn-action {{ background-color: #015249; color: white; padding: 10px 20px; text-decoration: none; border-radius: 5px; font-weight: bold; display: inline-block; margin-top: 15px; }}
        </style>
        </head>
        <body>
            <div class="container">
                <div class="header">
                    <h2>Nuevos Soportes PESV en Cola</h2>
                </div>
                <div class="content">
                    <p>Estimado Controlador PESV de <strong>{empresa_nombre}</strong>,</p>
                    <p>Un conductor aliado ha cargado soportes documentales para subsanar novedades de aptitud operativa y solicita validación para continuar su ruta:</p>

                    <div class="info-box">
                        <p><strong>Vehículo (Placa):</strong> {placa}</p>
                        <p><strong>Fecha de Carga:</strong> {datetime.now().strftime('%Y-%m-%d %H:%M')}</p>
                    </div>

                    <p style="margin-top: 20px; font-size: 14px; color: #555;">
                        Ingrese a la plataforma para revisar los documentos, actualizar las fechas de vencimiento y habilitar al conductor.
                    </p>
                </div>
                <div class="footer">
                    <p>Este es un mensaje automático generado por el sistema <strong>BQA-ONE / Energix360</strong>.</p>
                </div>
            </div>
        </body>
        </html>
        """

        msg = MIMEText(cuerpo, "html", "utf-8")
        msg["Subject"] = f"🔔 Acción Requerida: Validar Soportes PESV - Placa: {placa}"
        msg["From"] = email_from
        msg["To"] = ", ".join(destinatarios)
        msg["Message-ID"] = make_msgid()
        msg["Date"] = formatdate(localtime=True)
        msg["Reply-To"] = email_from

        with smtplib.SMTP(email_host, email_port) as server:
            server.starttls()
            server.login(email_user, email_pass)
            server.sendmail(email_user, destinatarios, msg.as_string())

        return True

    except Exception as e:
        print(f"Error enviando alerta PESV: {e}")
        return False