# MÓDULO: UNIVERSAL | SUBMÓDULO: APP_FACTORY | CONDICIÓN: OBLIGATORIO | TIPO: 1
# app/__init__.py
import os
import re
import json
import unicodedata
import importlib
from datetime import datetime, timedelta, timezone
from flask import (
    Flask,
    Blueprint,
    session,
    request,
    jsonify,
    flash,
    redirect,
    url_for
)
from flask_mysqldb import MySQL
from flask_login import LoginManager
from flask_wtf.csrf import CSRFProtect, CSRFError, generate_csrf
from dotenv import load_dotenv
from flask_bcrypt import Bcrypt

# Extensiones de aplicación Flask
mysql = MySQL()
bcrypt = Bcrypt()
login_manager = LoginManager()
csrf = CSRFProtect()


def _resolver_var_env(claves, default='', permitir_vacio=False):
    """
    Resuelve la primera variable de entorno presente según orden de prioridad.
    Cuando `permitir_vacio=True` (ej. contraseñas vacías de root en XAMPP),
    respeta una variable declarada como cadena vacía sin hacer fallback a otra clave.
    """
    for clave in claves:
        if clave in os.environ:
            valor = os.environ.get(clave, '')
            if permitir_vacio:
                return valor
            if str(valor).strip() != '':
                return str(valor).strip()
    return default


def obtener_config_bd_entorno(cargar_env=True):
    """
    Resuelve de forma unificada el entorno activo (desarrollo/local vs producción)
    y los parámetros de conexión MySQL desde variables de entorno (.env / os.environ).
    Prioridad de detección de entorno:
      1. Variable maestra `BQA_ENTORNO` o alias `APP_ENV`.
      2. Respaldo automático por ruta de producción `/home/baquiasoft`.
    Soporta tanto un único bloque (.env por servidor) como bloques separados
    (`MYSQL_*_LOCAL` / `MYSQL_*_PROD`) sin exponer credenciales en código (Ley 2).
    """
    if cargar_env:
        load_dotenv()

    entorno_raw = (
        os.environ.get('BQA_ENTORNO')
        or os.environ.get('APP_ENV')
        or ''
    ).strip().lower()

    if entorno_raw in ('produccion', 'prod', 'production', 'pythonanywhere'):
        en_produccion = True
    elif entorno_raw in ('desarrollo', 'dev', 'development', 'local', 'xampp'):
        en_produccion = False
    else:
        en_produccion = os.path.exists("/home/baquiasoft")

    entorno_canon = 'produccion' if en_produccion else 'desarrollo'

    if en_produccion:
        host = _resolver_var_env(
            ('MYSQL_HOST_PROD', 'DB_HOST_PROD', 'MYSQL_HOST', 'DB_HOST'),
            default='baquiasoft.mysql.pythonanywhere-services.com'
        )
        user = _resolver_var_env(
            ('MYSQL_USER_PROD', 'DB_USER_PROD', 'MYSQL_USER', 'DB_USER'),
            default='baquiasoft'
        )
        password = _resolver_var_env(
            ('MYSQL_PASSWORD_PROD', 'DB_PASS_PROD', 'MYSQL_PASSWORD', 'DB_PASS'),
            default='',
            permitir_vacio=True
        )
        db = _resolver_var_env(
            ('MYSQL_DB_PROD', 'DB_NAME_PROD', 'MYSQL_DB', 'DB_NAME'),
            default='baquiasoft$energix_v2'
        )
        port_raw = _resolver_var_env(
            ('MYSQL_PORT_PROD', 'DB_PORT_PROD', 'MYSQL_PORT', 'DB_PORT'),
            default='3306'
        )
    else:
        host = _resolver_var_env(
            ('MYSQL_HOST_LOCAL', 'DB_HOST_LOCAL', 'MYSQL_HOST', 'DB_HOST'),
            default='localhost'
        )
        user = _resolver_var_env(
            ('MYSQL_USER_LOCAL', 'DB_USER_LOCAL', 'MYSQL_USER', 'DB_USER'),
            default='root'
        )
        password = _resolver_var_env(
            ('MYSQL_PASSWORD_LOCAL', 'DB_PASS_LOCAL', 'MYSQL_PASSWORD', 'DB_PASS'),
            default='',
            permitir_vacio=True
        )
        db = _resolver_var_env(
            ('MYSQL_DB_LOCAL', 'DB_NAME_LOCAL', 'MYSQL_DB', 'DB_NAME'),
            default='energix_360'
        )
        port_raw = _resolver_var_env(
            ('MYSQL_PORT_LOCAL', 'DB_PORT_LOCAL', 'MYSQL_PORT', 'DB_PORT'),
            default='3306'
        )

    try:
        port = int(str(port_raw).strip())
    except (TypeError, ValueError):
        port = 3306

    return {
        'entorno': entorno_canon,
        'en_produccion': en_produccion,
        'en_pythonanywhere': en_produccion,
        'host': host,
        'user': user,
        'password': password,
        'db': db,
        'port': port
    }


def _quitar_acentos(texto):
    texto_norm = unicodedata.normalize('NFD', str(texto or ''))
    return ''.join(c for c in texto_norm if unicodedata.category(c) != 'Mn')


def _deduplicar_lista_orden(items):
    resultado = []
    vistos = set()
    for it in (items or []):
        val = str(it or '').strip()
        if val and val not in vistos:
            vistos.add(val)
            resultado.append(val)
    return resultado


def _parsear_cabecera_normativa(ruta_archivo):
    """
    Lee las primeras líneas de un archivo .py o .html y extrae pares CLAVE: VALOR
    de los marcadores normativos BQA-ONE (ej. MÓDULO, SUBMÓDULO, CONDICIÓN, TIPO, PAQUETE,
    CATEGORIA, COLUMNA_URE, NOMBRE_PAQUETE, DESCRIPCION, ICONO, BADGE_CLASS, PERFIL,
    ROL_BASE, TIPO_MODULO, RUTA).
    """
    meta = {}
    if not os.path.isfile(ruta_archivo):
        return meta
    try:
        with open(ruta_archivo, 'r', encoding='utf-8', errors='ignore') as fh:
            for _ in range(6):
                linea = fh.readline()
                if not linea:
                    break
                limpia = linea.strip()
                if limpia.startswith('<!--') and limpia.endswith('-->'):
                    limpia = limpia[4:-3].strip()
                elif limpia.startswith('#'):
                    limpia = limpia.lstrip('#').strip()
                else:
                    continue

                if '|' not in limpia and ':' not in limpia:
                    continue

                partes = [p.strip() for p in limpia.split('|') if ':' in p]
                if not partes:
                    continue

                for seg in partes:
                    k_raw, v_raw = seg.split(':', 1)
                    clave = _quitar_acentos(k_raw).strip().upper().replace(' ', '_')
                    valor = v_raw.strip()
                    if clave and valor:
                        meta[clave] = valor
                if meta:
                    break
    except Exception as e:
        print(f"[MATRIZ_MAESTRA] Aviso leyendo cabecera de {ruta_archivo}: {e}")
    return meta


def _archivo_declara_meta_paquete_py(ruta_py):
    """
    Verifica rápidamente sin importar el módulo si un archivo Python declara
    la constante estructurada BQA_PAQUETE_META para autodescubrimiento Plug & Play.
    """
    if not os.path.isfile(ruta_py):
        return False
    try:
        with open(ruta_py, 'r', encoding='utf-8', errors='ignore') as fh:
            contenido = fh.read(16384)
        return bool(re.search(r'^\s*BQA_PAQUETE_META\s*=', contenido, re.MULTILINE))
    except Exception:
        return False


def _extraer_templates_de_codigo_py(ruta_py):
    """
    Inspecciona el código fuente de un blueprint Python para descubrir todas las
    plantillas HTML renderizadas con render_template(...).
    """
    if not os.path.isfile(ruta_py):
        return []
    try:
        with open(ruta_py, 'r', encoding='utf-8', errors='ignore') as fh:
            codigo = fh.read()
        hallados = re.findall(r'render_template\(\s*[\'"]([^\'"]+\.html?)[\'"]', codigo)
        return _deduplicar_lista_orden(hallados)
    except Exception:
        return []


def _extraer_primera_ruta_get_de_codigo_py(ruta_py, url_prefix=''):
    """
    Extrae la primera ruta navegable declarada en un blueprint Python para inferir
    automáticamente la ruta directa de nuevos controladores u operadores.
    """
    if not os.path.isfile(ruta_py):
        return ''
    try:
        with open(ruta_py, 'r', encoding='utf-8', errors='ignore') as fh:
            codigo = fh.read()
        for match in re.finditer(r'@\w+\.route\(\s*[\'"]([^\'"]+)[\'"]([^)]*)\)', codigo):
            ruta_rel = match.group(1).strip()
            argumentos = match.group(2) or ''
            if '<' in ruta_rel or ruta_rel.startswith('/api/') or '/api/' in ruta_rel:
                continue
            if 'methods' in argumentos and not re.search(r'[\'"]GET[\'"]', argumentos, re.IGNORECASE):
                continue
            pref = (url_prefix or '').rstrip('/')
            if pref and not ruta_rel.startswith(pref):
                ruta_unida = f"{pref}/{ruta_rel.lstrip('/')}"
                return ruta_unida
            return ruta_rel
    except Exception:
        pass
    return ''


def _normalizar_categoria_paquete(valor_raw, clave_paquete=''):
    """
    Normaliza la división de negocio del paquete en MATRIZ_MAESTRA:
      - 'SAAS': División Software BQA-ONE (Flota, WMS, Mantenimiento, etc.).
      - 'SERVICIO_ENERGETICO': Servicios tecnológicos de Gestión Energética Baquía-EMS SAS (URE-GLP, etc.).
    """
    val = _quitar_acentos(valor_raw or '').strip().upper().replace(' ', '_')
    if val in ('SERVICIO_ENERGETICO', 'GESTION_ENERGETICA', 'ENERGETICO', 'ENERGIA', 'URE'):
        return 'SERVICIO_ENERGETICO'
    if str(clave_paquete or '').strip().upper().startswith('URE-'):
        return 'SERVICIO_ENERGETICO'
    return 'SAAS'


def _normalizar_entrada_paquete(clave_raw, cfg_raw):
    """
    Estandariza el contrato de cualquier paquete de MATRIZ_MAESTRA (SaaS o Servicio
    de Gestión Energética) garantizando presencia de categoría, columna_ure, metadatos UI,
    aliases, archivos backend/frontend, controladores del Hub de Operaciones y perfiles.
    """
    clave = str(clave_raw or cfg_raw.get('paquete') or '').strip().upper()
    cfg = dict(cfg_raw or {})

    categoria_norm = _normalizar_categoria_paquete(cfg.get('categoria'), clave_paquete=clave)

    columnas_ure_validas = {'URE_GLP', 'URE_COMBUSTIBLE', 'URE_ELECTRICIDAD', 'URE_CARBON', 'URE_SOLAR'}
    col_ure_raw = str(cfg.get('columna_ure') or '').strip().upper()
    if not col_ure_raw and clave == 'URE-GLP':
        col_ure_raw = 'URE_GLP'
    columna_ure_norm = col_ure_raw if col_ure_raw in columnas_ure_validas else ''

    badge_def = 'bg-danger' if categoria_norm == 'SERVICIO_ENERGETICO' else 'bg-info text-dark'
    chip_def = 'pkg-ure-glp' if categoria_norm == 'SERVICIO_ENERGETICO' else 'pkg-generic'
    badge_pkg = str(cfg.get('badge_class') or badge_def).strip()
    chip_pkg = str(cfg.get('chip_class') or chip_def).strip()

    archivos_backend = _deduplicar_lista_orden(cfg.get('archivos_backend', []))
    archivos_frontend = _deduplicar_lista_orden(cfg.get('archivos_frontend', []))

    for arch in cfg.get('archivos', []):
        arch_str = str(arch or '').strip()
        if not arch_str:
            continue
        if arch_str.endswith('.py') and arch_str not in archivos_backend:
            archivos_backend.append(arch_str)
        elif arch_str.endswith(('.html', '.htm')) and arch_str not in archivos_frontend:
            archivos_frontend.append(arch_str)

    submodulos = _deduplicar_lista_orden(
        [clave, clave.lower()] + list(cfg.get('submodulos_incluidos', []))
    )
    aliases_pkg = _deduplicar_lista_orden(
        [clave, clave.lower(), clave.lower().replace('-', '_'), clave.lower().replace('_', '-')]
        + list(cfg.get('aliases_paquete', []))
    )

    modulos_bd_raw = list(cfg.get('modulos_bd_incluidos', []))
    if not modulos_bd_raw:
        for sub_c in cfg.get('submodulos_incluidos', []):
            sub_s = str(sub_c or '').strip()
            if sub_s and sub_s.upper() != clave:
                modulos_bd_raw.append(sub_s)
                break
    modulos_bd_incluidos = _deduplicar_lista_orden([clave] + modulos_bd_raw)

    controladores_norm = []
    claves_ctrl_vistas = set()
    for ctrl in cfg.get('controladores_hub', []):
        if not isinstance(ctrl, dict) or not ctrl.get('clave'):
            continue
        c_clave = str(ctrl['clave']).strip().lower()
        if c_clave in claves_ctrl_vistas:
            continue
        claves_ctrl_vistas.add(c_clave)
        c_arch_html = str(ctrl.get('archivo') or '').strip()
        c_arch_py = str(ctrl.get('archivo_backend') or '').strip()
        if c_arch_html and c_arch_html not in archivos_frontend:
            archivos_frontend.append(c_arch_html)
        if c_arch_py and c_arch_py not in archivos_backend:
            archivos_backend.append(c_arch_py)
        controladores_norm.append({
            'clave': c_clave,
            'nombre': str(ctrl.get('nombre') or c_clave.replace('_', ' ').title()).strip(),
            'icono': str(ctrl.get('icono') or cfg.get('icono') or '🧩').strip(),
            'ruta': str(ctrl.get('ruta') or f'/router/{clave}').strip(),
            'endpoint': str(ctrl.get('endpoint') or '').strip(),
            'archivo': c_arch_html,
            'archivo_backend': c_arch_py,
            'paquete': clave,
            'categoria': categoria_norm,
            'badge_class': str(ctrl.get('badge_class') or badge_pkg).strip(),
            'chip_class': str(ctrl.get('chip_class') or chip_pkg).strip(),
            'descripcion': str(ctrl.get('descripcion') or f'Consola operativa de {clave}.').strip(),
            'aliases': _deduplicar_lista_orden(
                [a.lower() for a in ctrl.get('aliases', []) if str(a or '').strip()]
            )
        })

    perfiles_norm = []
    claves_perf_vistas = set()
    for perf in cfg.get('perfiles', []):
        if not isinstance(perf, dict) or not perf.get('perfil'):
            continue
        p_nom = str(perf['perfil']).strip().lower()
        if p_nom in claves_perf_vistas:
            continue
        claves_perf_vistas.add(p_nom)
        p_arch = str(perf.get('archivo') or 'A_dashboard_universal.html').strip()
        if p_arch.endswith(('.html', '.htm')) and p_arch != 'A_dashboard_universal.html' and p_arch not in archivos_frontend:
            archivos_frontend.append(p_arch)
        perfiles_norm.append({
            'perfil': p_nom,
            'operacion': str(perf.get('operacion') or clave).strip(),
            'archivo': p_arch,
            'ruta_directa': str(perf.get('ruta_directa') or '').strip(),
            'endpoint_directo': str(perf.get('endpoint_directo') or '').strip(),
            'accion_enrutamiento': str(perf.get('accion_enrutamiento') or ('redirect' if (perf.get('ruta_directa') or perf.get('endpoint_directo')) else 'auto')).strip().lower(),
            'tipo_modulo': str(perf.get('tipo_modulo') or 'operativo').strip().lower(),
            'rol_base': str(perf.get('rol_base') or ('controlador' if p_nom.startswith('controlador') else 'operador')).strip().lower(),
            'paquete': clave,
            'categoria': categoria_norm,
            'multi_sesion': bool(perf.get('multi_sesion', False)),
            'aliases': _deduplicar_lista_orden(
                [a.lower() for a in perf.get('aliases', []) if str(a or '').strip()]
            )
        })

    archivos_unificados = _deduplicar_lista_orden(archivos_frontend + archivos_backend)

    return {
        'paquete': clave,
        'categoria': categoria_norm,
        'columna_ure': columna_ure_norm,
        'nombre_comercial': str(
            cfg.get('nombre_comercial') or f"Paquete {clave.replace('-', ' ').replace('_', ' ').title()}"
        ).strip(),
        'descripcion': str(
            cfg.get('descripcion') or f"Paquete modular Plug & Play {clave}."
        ).strip(),
        'icono': str(cfg.get('icono') or '🧩').strip(),
        'badge_class': badge_pkg,
        'chip_class': chip_pkg,
        'aliases_paquete': aliases_pkg,
        'submodulos_incluidos': submodulos,
        'modulos_bd_incluidos': modulos_bd_incluidos,
        'archivos_backend': archivos_backend,
        'archivos_frontend': archivos_frontend,
        'archivos': archivos_unificados,
        'controladores_hub': controladores_norm,
        'perfiles': perfiles_norm
    }


def _fusionar_config_paquete(base_cfg, extra_cfg):
    """
    Fusiona de manera idempotente metadatos, categoría, columna_ure, archivos backend/frontend,
    controladores y perfiles sobre un paquete existente en MATRIZ_MAESTRA.
    """
    clave = str(base_cfg.get('paquete') or extra_cfg.get('paquete') or '').strip().upper()
    combinado = dict(base_cfg)

    for campo_txt in (
        'nombre_comercial',
        'descripcion',
        'icono',
        'badge_class',
        'chip_class',
        'categoria',
        'columna_ure'
    ):
        if extra_cfg.get(campo_txt):
            combinado[campo_txt] = extra_cfg[campo_txt]

    combinado['aliases_paquete'] = _deduplicar_lista_orden(
        list(base_cfg.get('aliases_paquete', [])) + list(extra_cfg.get('aliases_paquete', []))
    )
    combinado['submodulos_incluidos'] = _deduplicar_lista_orden(
        list(base_cfg.get('submodulos_incluidos', [])) + list(extra_cfg.get('submodulos_incluidos', []))
    )
    combinado['modulos_bd_incluidos'] = _deduplicar_lista_orden(
        list(base_cfg.get('modulos_bd_incluidos', [])) + list(extra_cfg.get('modulos_bd_incluidos', []))
    )
    combinado['archivos_backend'] = _deduplicar_lista_orden(
        list(base_cfg.get('archivos_backend', [])) + list(extra_cfg.get('archivos_backend', []))
    )
    combinado['archivos_frontend'] = _deduplicar_lista_orden(
        list(base_cfg.get('archivos_frontend', [])) + list(extra_cfg.get('archivos_frontend', []))
    )
    combinado['archivos'] = _deduplicar_lista_orden(
        list(base_cfg.get('archivos', [])) + list(extra_cfg.get('archivos', []))
    )

    mapa_ctrl = {
        str(c['clave']).strip().lower(): dict(c)
        for c in base_cfg.get('controladores_hub', [])
        if isinstance(c, dict) and c.get('clave')
    }
    for c_nuevo in extra_cfg.get('controladores_hub', []):
        if not isinstance(c_nuevo, dict) or not c_nuevo.get('clave'):
            continue
        c_key = str(c_nuevo['clave']).strip().lower()
        if c_key in mapa_ctrl:
            existente = mapa_ctrl[c_key]
            aliases_comb = _deduplicar_lista_orden(
                list(existente.get('aliases', [])) + list(c_nuevo.get('aliases', []))
            )
            existente.update({k: v for k, v in c_nuevo.items() if v})
            existente['aliases'] = aliases_comb
        else:
            mapa_ctrl[c_key] = dict(c_nuevo)
    combinado['controladores_hub'] = list(mapa_ctrl.values())

    mapa_perf = {
        str(p['perfil']).strip().lower(): dict(p)
        for p in base_cfg.get('perfiles', [])
        if isinstance(p, dict) and p.get('perfil')
    }
    for p_nuevo in extra_cfg.get('perfiles', []):
        if not isinstance(p_nuevo, dict) or not p_nuevo.get('perfil'):
            continue
        p_key = str(p_nuevo['perfil']).strip().lower()
        if p_key in mapa_perf:
            existente_p = mapa_perf[p_key]
            aliases_p_comb = _deduplicar_lista_orden(
                list(existente_p.get('aliases', [])) + list(p_nuevo.get('aliases', []))
            )
            multi_comb = bool(existente_p.get('multi_sesion') or p_nuevo.get('multi_sesion'))
            existente_p.update({k: v for k, v in p_nuevo.items() if v is not None and v != ''})
            existente_p['aliases'] = aliases_p_comb
            existente_p['multi_sesion'] = multi_comb
        else:
            mapa_perf[p_key] = dict(p_nuevo)
    combinado['perfiles'] = list(mapa_perf.values())

    return _normalizar_entrada_paquete(clave, combinado)


def _construir_matriz_maestra_paquetes():
    """
    Construye el catálogo maestro BQA-ONE estructurado en dos divisiones de negocio:
      1. División Software SaaS (`categoria: 'SAAS'`): FLOTA-CARGA, WMS, MANTENIMIENTO.
      2. División Servicios de Gestión Energética Baquía-EMS SAS (`categoria: 'SERVICIO_ENERGETICO'`):
         URE-GLP (GLP Granjas Avícolas + Gestión Avícola + PWA Offline + Validación de Facturas GLP),
         sincronizado con la columna `empresas.URE_GLP`.
    No incluye hubs ni paquetes vacíos para energías aún no desarrolladas (Electricidad, Solar, Diésel, Carbón).
    """
    catalogo_raw = {
        'FLOTA-CARGA': {
            'nombre_comercial': 'Paquete Flota y Transporte de Carga (Flota + PESV + Mantenimiento Flota)',
            'paquete': 'FLOTA-CARGA',
            'categoria': 'SAAS',
            'columna_ure': '',
            'icono': '🚛',
            'badge_class': 'bg-success',
            'chip_class': 'pkg-flota-carga',
            'descripcion': 'Gestión operativa de flota de carga, parque automotor, operadores en ruta, PESV y mantenimiento preventivo/correctivo de flota.',
            'aliases_paquete': [
                'flota-carga',
                'flota_carga',
                'flotacarga',
                'flota',
                'controlador_flota',
                'operador_flota',
                'pesv',
                'mantenimiento_flota'
            ],
            'submodulos_incluidos': [
                'FLOTA-CARGA',
                'flota',
                'controlador_flota',
                'operador_flota',
                'pesv',
                'mantenimiento_flota',
                'combustible',
                'preoperacional'
            ],
            'modulos_bd_incluidos': [
                'FLOTA-CARGA',
                'flota'
            ],
            'archivos_backend': [
                'B_bp_controlador_flotacarga.py',
                'B_bp_flotacarga_operativa.py',
                'C_bp_hub_herramientas_flotacarga.py',
                'B_bp_flotacarga_flota.py',
                'B_bp_operador_flotacarga.py',
                'B_bp_validacion_terceros_carga.py',
                'C_bp_preoperacional.py',
                'C_bp_combustible_flota.py',
                'B_bp_controlador_pesv.py',
                'C_bp_auditorias_PESV.py',
                'C_bp_modulo_mantenimiento_flota.py'
            ],
            'archivos_frontend': [
                'B_modulo_controlador_flotacarga.html',
                'B_flotacarga_operativa.html',
                'C_hub_herramientas_flotacarga.html',
                'B_flotacarga_flota.html',
                'B_modulo_operador_flotacarga.html',
                'B_validacion_terceros_carga.html',
                'B_exito_preoperacional_tercero.html',
                'C_preoperacional_tc.html',
                'C_combustible_flota.html',
                'B_controlador_pesv.html',
                'C_auditorias_PESV.html',
                'C_modulo_mantenimiento_flota.html'
            ],
            'controladores_hub': [
                {
                    'clave': 'controlador_flotacarga',
                    'nombre': 'Controlador de Flota de Carga',
                    'icono': '🚛',
                    'ruta': '/gestor_flota/dashboard',
                    'archivo': 'B_modulo_controlador_flotacarga.html',
                    'archivo_backend': 'B_bp_controlador_flotacarga.py',
                    'paquete': 'FLOTA-CARGA',
                    'descripcion': 'Gestión operativa general, monitoreo satelital, rutas, códigos QR, parque automotor y herramientas de flota.',
                    'aliases': ['gestor_flotacarga', 'controlador_transportecarga', 'controlador_flota']
                },
                {
                    'clave': 'controlador_mantenimiento_flota',
                    'nombre': 'Controlador Mantenimiento de Flota',
                    'icono': '🛠️',
                    'ruta': '/mantenimiento_flota/dashboard',
                    'archivo': 'C_modulo_mantenimiento_flota.html',
                    'archivo_backend': 'C_bp_modulo_mantenimiento_flota.py',
                    'paquete': 'FLOTA-CARGA',
                    'descripcion': 'Tablero en vivo de alertas viales/preoperacionales, línea base preventiva por tipología y calendario de taller.',
                    'aliases': ['controlador_mantenimiento_flotacarga', 'mantenimiento_flotacarga', 'mantenimiento_flota']
                },
                {
                    'clave': 'controlador_pesv',
                    'nombre': 'Controlador Seguridad Vial (PESV)',
                    'icono': '🛡️',
                    'ruta': '/gestor_flota/pesv_bp/',
                    'endpoint': 'controlador_pesv.index_pesv',
                    'archivo': 'B_controlador_pesv.html',
                    'archivo_backend': 'B_bp_controlador_pesv.py',
                    'paquete': 'FLOTA-CARGA',
                    'descripcion': 'Indicadores del Plan Estratégico de Seguridad Vial, auditorías de flota, verificación documental y preoperacionales.',
                    'aliases': ['pesv']
                }
            ],
            'perfiles': [
                {
                    'perfil': 'controlador_flotacarga',
                    'operacion': 'FLOTA-CARGA',
                    'archivo': 'B_modulo_controlador_flotacarga.html',
                    'ruta_directa': '/gestor_flota/dashboard',
                    'accion_enrutamiento': 'redirect',
                    'tipo_modulo': 'operativo',
                    'rol_base': 'controlador',
                    'paquete': 'FLOTA-CARGA',
                    'multi_sesion': True,
                    'aliases': ['gestor_flotacarga', 'controlador_transportecarga']
                },
                {
                    'perfil': 'controlador_mantenimiento_flota',
                    'operacion': 'FLOTA-CARGA',
                    'archivo': 'C_modulo_mantenimiento_flota.html',
                    'ruta_directa': '/mantenimiento_flota/dashboard',
                    'accion_enrutamiento': 'redirect',
                    'tipo_modulo': 'operativo',
                    'rol_base': 'controlador',
                    'paquete': 'FLOTA-CARGA',
                    'aliases': ['controlador_mantenimiento_flotacarga']
                },
                {
                    'perfil': 'controlador_pesv',
                    'operacion': 'FLOTA-CARGA',
                    'archivo': 'B_controlador_pesv.html',
                    'ruta_directa': '/gestor_flota/pesv_bp/',
                    'endpoint_directo': 'controlador_pesv.index_pesv',
                    'accion_enrutamiento': 'redirect',
                    'tipo_modulo': 'operativo',
                    'rol_base': 'controlador',
                    'paquete': 'FLOTA-CARGA',
                    'aliases': []
                },
                {
                    'perfil': 'operador_flotacarga',
                    'operacion': 'FLOTA-CARGA',
                    'archivo': 'B_modulo_operador_flotacarga.html',
                    'accion_enrutamiento': 'template',
                    'tipo_modulo': 'operativo',
                    'rol_base': 'operador',
                    'paquete': 'FLOTA-CARGA',
                    'aliases': []
                }
            ]
        },
        'WMS': {
            'nombre_comercial': 'Paquete Gestión de Bodegas y Despachos (WMS)',
            'paquete': 'WMS',
            'categoria': 'SAAS',
            'columna_ure': '',
            'icono': '📦',
            'badge_class': 'bg-primary',
            'chip_class': 'pkg-wms',
            'descripcion': 'Control logístico de alistamiento en vivo, sistema ANDON, rutas de pasillos, picking móvil por código de barras y auditoría de despacho.',
            'aliases_paquete': [
                'wms',
                'bodegas',
                'aws'
            ],
            'submodulos_incluidos': [
                'WMS',
                'bodegas'
            ],
            'modulos_bd_incluidos': [
                'WMS',
                'bodegas'
            ],
            'archivos_backend': [
                'B_bp_controlador_bodegas.py',
                'B_bp_operador_bodegas.py',
                'B_bp_verificador_bodegas.py'
            ],
            'archivos_frontend': [
                'B_modulo_controlador_bodegas.html',
                'B_manual_operacion_wms.html',
                'B_modulo_operador_bodegas.html',
                'B_verificador_bodegas.html'
            ],
            'controladores_hub': [
                {
                    'clave': 'controlador_bodegas',
                    'nombre': 'Controlador de Bodegas (WMS)',
                    'icono': '📦',
                    'ruta': '/B_modulo_controlador_bodegas.html',
                    'endpoint': 'bodegas.control_logistica',
                    'archivo': 'B_modulo_controlador_bodegas.html',
                    'archivo_backend': 'B_bp_controlador_bodegas.py',
                    'paquete': 'WMS',
                    'descripcion': 'Monitoreo de alistamiento en vivo, consola ANDON, asignación de muelles/marcas, catálogo maestro y actas de despacho.',
                    'aliases': ['controlador_logistica']
                }
            ],
            'perfiles': [
                {
                    'perfil': 'controlador_bodegas',
                    'operacion': 'WMS',
                    'archivo': 'B_modulo_controlador_bodegas.html',
                    'ruta_directa': '/B_modulo_controlador_bodegas.html',
                    'endpoint_directo': 'bodegas.control_logistica',
                    'accion_enrutamiento': 'redirect',
                    'tipo_modulo': 'operativo',
                    'rol_base': 'controlador',
                    'paquete': 'WMS',
                    'aliases': ['controlador_logistica']
                },
                {
                    'perfil': 'operador_bodegas',
                    'operacion': 'WMS',
                    'archivo': 'B_modulo_operador_bodegas.html',
                    'ruta_directa': '/B_modulo_operador_bodegas.html',
                    'endpoint_directo': 'oper_bodegas.bodega_operativa',
                    'accion_enrutamiento': 'redirect',
                    'tipo_modulo': 'operativo',
                    'rol_base': 'operador',
                    'paquete': 'WMS',
                    'multi_sesion': True,
                    'aliases': ['operador_logistica']
                },
                {
                    'perfil': 'verificador_bodegas',
                    'operacion': 'WMS',
                    'archivo': 'B_verificador_bodegas.html',
                    'ruta_directa': '/B_verificador_bodegas.html',
                    'endpoint_directo': 'verificador_bodegas.bodega_verificador',
                    'accion_enrutamiento': 'redirect',
                    'tipo_modulo': 'operativo',
                    'rol_base': 'operador',
                    'paquete': 'WMS',
                    'multi_sesion': True,
                    'aliases': ['verificador_logistica']
                }
            ]
        },
        'MANTENIMIENTO': {
            'nombre_comercial': 'Paquete Gestión de Mantenimiento y Activos',
            'paquete': 'MANTENIMIENTO',
            'categoria': 'SAAS',
            'columna_ure': '',
            'icono': '🔧',
            'badge_class': 'bg-warning text-dark',
            'chip_class': 'pkg-mantenimiento',
            'descripcion': 'Gestión integral de clientes, sedes, activos propios/terceros/comodato, recepción PQRS WhatsApp, asignación técnica, costos e inspecciones.',
            'aliases_paquete': [
                'mantenimiento',
                'operador_mantenimiento'
            ],
            'submodulos_incluidos': [
                'MANTENIMIENTO',
                'mantenimiento'
            ],
            'modulos_bd_incluidos': [
                'MANTENIMIENTO',
                'mantenimiento'
            ],
            'archivos_backend': [
                'B_bp_controlador_mantenimiento.py',
                'B_bp_operador_mantenimiento.py'
            ],
            'archivos_frontend': [
                'B_controlador_mantenimiento.html',
                'B_operador_mantenimiento.html'
            ],
            'controladores_hub': [
                {
                    'clave': 'controlador_mantenimiento',
                    'nombre': 'Controlador de Mantenimiento y Activos',
                    'icono': '🔧',
                    'ruta': '/B_controlador_mantenimiento.html',
                    'archivo': 'B_controlador_mantenimiento.html',
                    'archivo_backend': 'B_bp_controlador_mantenimiento.py',
                    'paquete': 'MANTENIMIENTO',
                    'descripcion': 'Administración de clientes y activos, bandeja PQRS WhatsApp, asignación de técnicos, costos de ejecución e informes PDF.',
                    'aliases': ['webmaster_controlador_mantenimiento']
                }
            ],
            'perfiles': [
                {
                    'perfil': 'controlador_mantenimiento',
                    'operacion': 'MANTENIMIENTO',
                    'archivo': 'B_controlador_mantenimiento.html',
                    'ruta_directa': '/B_controlador_mantenimiento.html',
                    'accion_enrutamiento': 'redirect',
                    'tipo_modulo': 'operativo',
                    'rol_base': 'controlador',
                    'paquete': 'MANTENIMIENTO',
                    'aliases': ['webmaster_controlador_mantenimiento']
                },
                {
                    'perfil': 'operador_mantenimiento',
                    'operacion': 'MANTENIMIENTO',
                    'archivo': 'B_operador_mantenimiento.html',
                    'ruta_directa': '/B_operador_mantenimiento.html',
                    'accion_enrutamiento': 'redirect',
                    'tipo_modulo': 'operativo',
                    'rol_base': 'operador',
                    'paquete': 'MANTENIMIENTO',
                    'aliases': []
                }
            ]
        },
        'URE-GLP': {
            'nombre_comercial': 'Servicio Gestión Energética GLP y Avícola PWA (Baquía-EMS)',
            'paquete': 'URE-GLP',
            'categoria': 'SERVICIO_ENERGETICO',
            'columna_ure': 'URE_GLP',
            'icono': '🔥',
            'badge_class': 'bg-danger',
            'chip_class': 'pkg-ure-glp',
            'descripcion': 'Soporte tecnológico Baquía-EMS SAS: operación GLP en granjas avícolas, PWA Offline de campo, validación fotográfica de tanqueos, simulación y aprobación de pedidos, kárdex térmico y validación de facturas GLP.',
            'aliases_paquete': [
                'ure-glp',
                'ure_glp',
                'gas',
                'glp',
                'avicola',
                'facturas_glp',
                'energia_glp'
            ],
            'submodulos_incluidos': [
                'URE-GLP',
                'ure_glp',
                'gas',
                'glp',
                'avicola',
                'facturas_glp'
            ],
            'modulos_bd_incluidos': [
                'URE-GLP',
                'gas',
                'avicola'
            ],
            'archivos_backend': [
                'B_bp_supervisorgas.py',
                'B_bp_operador_glp.py',
                'A_bp_pwa_Avicola.py',
                'bp_901811727_energia_glp.py'
            ],
            'archivos_frontend': [
                'B_controladorgas.html',
                'B_operador_glp.html',
                'B_operador_glp_offline.html',
                'A_gestion_avicola_offline.html',
                'C_facturas_glp.html'
            ],
            'controladores_hub': [
                {
                    'clave': 'controlador_glp',
                    'nombre': 'Controlador Gestión Energética GLP',
                    'icono': '🔥',
                    'ruta': '/controlador_glp/dashboard',
                    'endpoint': 'bp_supervisorgas.panel_supervisor',
                    'archivo': 'B_controladorgas.html',
                    'archivo_backend': 'B_bp_supervisorgas.py',
                    'paquete': 'URE-GLP',
                    'descripcion': 'Aprobación y simulación de pedidos GLP, validación de tanqueos con fotos testigo, informes de eficiencia térmica, códigos QR de granjas y facturas.',
                    'aliases': ['supervisor_gas', 'controlador_gas']
                }
            ],
            'perfiles': [
                {
                    'perfil': 'controlador_glp',
                    'operacion': 'gas',
                    'archivo': 'B_controladorgas.html',
                    'ruta_directa': '/controlador_glp/dashboard',
                    'endpoint_directo': 'bp_supervisorgas.panel_supervisor',
                    'accion_enrutamiento': 'redirect',
                    'tipo_modulo': 'operativo',
                    'rol_base': 'controlador',
                    'paquete': 'URE-GLP',
                    'multi_sesion': True,
                    'aliases': ['supervisor_gas', 'controlador_gas']
                },
                {
                    'perfil': 'operador_glp',
                    'operacion': 'gas',
                    'archivo': 'B_operador_glp.html',
                    'accion_enrutamiento': 'template',
                    'tipo_modulo': 'operativo',
                    'rol_base': 'operador',
                    'paquete': 'URE-GLP',
                    'multi_sesion': False,
                    'aliases': ['operador_gas']
                },
                {
                    'perfil': 'verificador_facturas_glp',
                    'operacion': 'gas',
                    'archivo': 'C_facturas_glp.html',
                    'ruta_directa': '/glp/facturas',
                    'endpoint_directo': 'bp_glp.ver_facturas_glp',
                    'accion_enrutamiento': 'redirect',
                    'tipo_modulo': 'operativo',
                    'rol_base': 'operador',
                    'paquete': 'URE-GLP',
                    'multi_sesion': False,
                    'aliases': ['controlfacturas_gas', 'validador_facturas_glp']
                }
            ]
        }
    }

    return {k: _normalizar_entrada_paquete(k, v) for k, v in catalogo_raw.items()}


def _inferir_perfil_y_controlador_blueprint(clave_pkg, nombre_py, meta_header, templates_py, ruta_get):
    """
    Construye automáticamente el descriptor de perfil y (si aplica) tarjeta de controlador
    para nuevos archivos backend agregados mediante marcador PAQUETE en su cabecera.
    """
    stem = os.path.splitext(nombre_py)[0]
    stem_limpio = re.sub(r'^[ABC]_bp_', '', stem, flags=re.IGNORECASE).strip().lower()

    perfil_header = str(meta_header.get('PERFIL') or '').strip().lower()
    rol_base = str(meta_header.get('ROL_BASE') or '').strip().lower()
    tipo_modulo = str(meta_header.get('TIPO_MODULO') or 'operativo').strip().lower()

    if not perfil_header:
        if any(stem_limpio.startswith(pref) for pref in ('controlador_', 'operador_', 'verificador_', 'gestor_')):
            perfil_header = stem_limpio

    if not perfil_header:
        return [], []

    if not rol_base:
        if perfil_header.startswith(('controlador_', 'gestor_')):
            rol_base = 'controlador'
        elif perfil_header.startswith('admin'):
            rol_base = 'administrador'
        else:
            rol_base = 'operador'

    archivo_html = str(
        meta_header.get('ARCHIVO_DESTINO')
        or (templates_py[0] if templates_py else f"B_{perfil_header}.html")
    ).strip()
    ruta_final = str(meta_header.get('RUTA') or ruta_get or '').strip()

    perfiles = [{
        'perfil': perfil_header,
        'operacion': clave_pkg,
        'archivo': archivo_html,
        'ruta_directa': ruta_final,
        'accion_enrutamiento': 'redirect' if ruta_final else 'auto',
        'tipo_modulo': tipo_modulo,
        'rol_base': rol_base,
        'paquete': clave_pkg,
        'aliases': []
    }]

    controladores = []
    if rol_base == 'controlador':
        controladores.append({
            'clave': perfil_header,
            'nombre': str(
                meta_header.get('NOMBRE_CONTROLADOR')
                or meta_header.get('SUBMODULO')
                or perfil_header.replace('_', ' ').title()
            ).strip(),
            'icono': str(meta_header.get('ICONO') or '🧩').strip(),
            'ruta': ruta_final or f"/router/{clave_pkg}",
            'archivo': archivo_html,
            'archivo_backend': nombre_py,
            'paquete': clave_pkg,
            'descripcion': str(
                meta_header.get('DESCRIPCION')
                or f"Consola de control operativo del paquete {clave_pkg}."
            ).strip(),
            'aliases': []
        })

    return perfiles, controladores


def _registrar_blueprint_seguro(app_obj, modulo_stem, attrs_blueprint, obligatorio=False):
    """
    Importa y registra un Blueprint en `app_obj` de forma resiliente (Plug & Play):
    - Verifica previamente si `app/blueprints/{modulo_stem}.py` existe en disco.
    - Si NO existe en disco:
        * `obligatorio=True`: lanza ModuleNotFoundError inmediato (núcleo crítico).
        * `obligatorio=False`: omite limpiamente con aviso informativo sin abortar Flask.
    - Si SÍ existe en disco: importa el módulo (propagando cualquier error interno real),
      resuelve el atributo Blueprint (soportando tupla de alias) y evita doble registro.
    """
    ruta_py = os.path.join(app_obj.root_path, 'blueprints', f"{modulo_stem}.py")
    if not os.path.isfile(ruta_py):
        if obligatorio:
            raise ModuleNotFoundError(
                f"[APP_FACTORY] Blueprint obligatorio no encontrado en disco: app/blueprints/{modulo_stem}.py"
            )
        print(f"[APP_FACTORY] Blueprint opcional/retirado ausente en disco (omitido): {modulo_stem}.py")
        return False

    mod = importlib.import_module(f"app.blueprints.{modulo_stem}")

    candidatos = (
        [attrs_blueprint]
        if isinstance(attrs_blueprint, str)
        else list(attrs_blueprint or [])
    )

    bp_inst = None
    for nombre_attr in candidatos:
        attr_val = getattr(mod, nombre_attr, None)
        if isinstance(attr_val, Blueprint):
            bp_inst = attr_val
            break

    if bp_inst is None:
        encontrados = [
            v for v in mod.__dict__.values()
            if isinstance(v, Blueprint)
        ]
        if len(encontrados) == 1:
            bp_inst = encontrados[0]

    if bp_inst is None:
        mensaje_err = (
            f"[APP_FACTORY] No se encontró una instancia Blueprint válida ({candidatos}) "
            f"dentro de app/blueprints/{modulo_stem}.py"
        )
        if obligatorio:
            raise ImportError(mensaje_err)
        print(mensaje_err)
        return False

    if bp_inst.name not in app_obj.blueprints:
        app_obj.register_blueprint(bp_inst)
    return True


def sincronizar_matriz_maestra_dinamica(app_obj, registrar_blueprints=False):
    """
    Sincroniza y autodescubre de forma 100% dinámica nuevos paquetes (SaaS o Servicios
    de Gestión Energética) y nuevos archivos backend (.py) y frontend (.html) sin requerir
    listas rígidas quemadas:
      1. Carga catálogo base y manifiesto opcional app/matriz_paquetes.json.
      2. Escanea app/blueprints/*.py detectando BQA_PAQUETE_META, marcador PAQUETE: en
         Línea 1 o pertenencia a paquetes existentes, autodescubriendo sus plantillas
         render_template(...) y auto-registrando nuevos Blueprints en Flask.
      3. Escanea app/templates/*.html detectando marcador PAQUETE: en Línea 1.
      4. Almacena la matriz resultante en app_obj.config['MATRIZ_MAESTRA'] (Ley 2: Cero Globales).
    """
    matriz = _construir_matriz_maestra_paquetes()

    root_dir = app_obj.root_path
    dir_blueprints = os.path.join(root_dir, 'blueprints')
    dir_templates = os.path.join(root_dir, 'templates')
    ruta_json = os.path.join(root_dir, 'matriz_paquetes.json')

    # 1. Extensión declarativa opcional mediante app/matriz_paquetes.json
    if os.path.isfile(ruta_json):
        try:
            with open(ruta_json, 'r', encoding='utf-8') as f_json:
                data_json = json.load(f_json)
            if isinstance(data_json, dict):
                for k_pkg, v_pkg in data_json.items():
                    if not isinstance(v_pkg, dict):
                        continue
                    clave_up = str(k_pkg or '').strip().upper()
                    if not clave_up:
                        continue
                    norm_json = _normalizar_entrada_paquete(clave_up, v_pkg)
                    if clave_up in matriz:
                        matriz[clave_up] = _fusionar_config_paquete(matriz[clave_up], norm_json)
                    else:
                        matriz[clave_up] = norm_json
        except Exception as e_json:
            print(f"[MATRIZ_MAESTRA] Error procesando matriz_paquetes.json: {e_json}")

    # Mapa inverso de archivo backend -> paquete ya conocido
    mapa_py_a_paquete = {}
    for k_pkg, cfg_pkg in matriz.items():
        for py_file in cfg_pkg.get('archivos_backend', []):
            mapa_py_a_paquete[py_file] = k_pkg

    puede_registrar_bp = bool(
        registrar_blueprints and not getattr(app_obj, '_got_first_request', False)
    )

    # 2. Escaneo de app/blueprints/*.py (Backend + Autodescubrimiento de Blueprints y Plantillas)
    if os.path.isdir(dir_blueprints):
        for nombre_arch in sorted(os.listdir(dir_blueprints)):
            if not nombre_arch.endswith('.py') or nombre_arch.startswith('__'):
                continue

            ruta_py = os.path.join(dir_blueprints, nombre_arch)
            meta_hdr = _parsear_cabecera_normativa(ruta_py)
            paquete_hdr = str(meta_hdr.get('PAQUETE') or '').strip().upper()
            tiene_const_meta = _archivo_declara_meta_paquete_py(ruta_py)
            paquete_conocido = mapa_py_a_paquete.get(nombre_arch, '')

            clave_destino = paquete_hdr or paquete_conocido
            if not clave_destino and not tiene_const_meta:
                continue

            mod_importado = None
            blueprints_modulo = []
            meta_modulo_py = {}

            if tiene_const_meta or paquete_hdr or puede_registrar_bp:
                stem = os.path.splitext(nombre_arch)[0]
                try:
                    mod_importado = importlib.import_module(f"app.blueprints.{stem}")
                    raw_meta_attr = getattr(mod_importado, 'BQA_PAQUETE_META', None)
                    if isinstance(raw_meta_attr, dict):
                        meta_modulo_py = dict(raw_meta_attr)
                        if not clave_destino and meta_modulo_py.get('paquete'):
                            clave_destino = str(meta_modulo_py['paquete']).strip().upper()

                    for val_attr in mod_importado.__dict__.values():
                        if isinstance(val_attr, Blueprint) and val_attr not in blueprints_modulo:
                            blueprints_modulo.append(val_attr)

                    if puede_registrar_bp:
                        for bp_inst in blueprints_modulo:
                            if bp_inst.name not in app_obj.blueprints:
                                app_obj.register_blueprint(bp_inst)
                except Exception as e_imp:
                    print(f"[MATRIZ_MAESTRA] Error importando/registrando blueprint {nombre_arch}: {e_imp}")

            if not clave_destino:
                continue

            if clave_destino not in matriz:
                matriz[clave_destino] = _normalizar_entrada_paquete(clave_destino, {
                    'paquete': clave_destino,
                    'categoria': meta_hdr.get('CATEGORIA') or 'SAAS',
                    'columna_ure': meta_hdr.get('COLUMNA_URE') or '',
                    'nombre_comercial': meta_hdr.get('NOMBRE_PAQUETE') or f"Paquete {clave_destino.replace('-', ' ').replace('_', ' ').title()}",
                    'descripcion': meta_hdr.get('DESCRIPCION') or f"Paquete operativo Plug & Play {clave_destino}.",
                    'icono': meta_hdr.get('ICONO') or '🧩',
                    'badge_class': meta_hdr.get('BADGE_CLASS') or ''
                })

            templates_referenciados = [
                tpl for tpl in _extraer_templates_de_codigo_py(ruta_py)
                if os.path.isfile(os.path.join(dir_templates, tpl))
            ]

            submodulos_extra = []
            if meta_hdr.get('SUBMODULO'):
                submodulos_extra.append(str(meta_hdr['SUBMODULO']).strip().lower())

            url_pref = blueprints_modulo[0].url_prefix if blueprints_modulo and blueprints_modulo[0].url_prefix else ''
            ruta_get = _extraer_primera_ruta_get_de_codigo_py(ruta_py, url_prefix=url_pref)

            perfiles_inf, ctrls_inf = [], []
            if (paquete_hdr and not paquete_conocido) and not meta_modulo_py.get('perfiles'):
                perfiles_inf, ctrls_inf = _inferir_perfil_y_controlador_blueprint(
                    clave_destino,
                    nombre_arch,
                    meta_hdr,
                    templates_referenciados,
                    ruta_get
                )

            delta_pkg = {
                'paquete': clave_destino,
                'categoria': meta_hdr.get('CATEGORIA') or matriz[clave_destino].get('categoria', 'SAAS'),
                'columna_ure': meta_hdr.get('COLUMNA_URE') or matriz[clave_destino].get('columna_ure', ''),
                'archivos_backend': [nombre_arch],
                'archivos_frontend': templates_referenciados,
                'submodulos_incluidos': submodulos_extra,
                'perfiles': perfiles_inf,
                'controladores_hub': ctrls_inf
            }
            if meta_modulo_py:
                delta_pkg = _fusionar_config_paquete(
                    _normalizar_entrada_paquete(clave_destino, delta_pkg),
                    _normalizar_entrada_paquete(clave_destino, meta_modulo_py)
                )

            matriz[clave_destino] = _fusionar_config_paquete(matriz[clave_destino], delta_pkg)

    # 3. Escaneo de app/templates/*.html con marcador explícito PAQUETE: en Línea 1
    if os.path.isdir(dir_templates):
        for nombre_html in sorted(os.listdir(dir_templates)):
            if not nombre_html.endswith(('.html', '.htm')):
                continue
            ruta_html = os.path.join(dir_templates, nombre_html)
            meta_tpl = _parsear_cabecera_normativa(ruta_html)
            pkg_tpl = str(meta_tpl.get('PAQUETE') or '').strip().upper()
            if not pkg_tpl:
                continue

            if pkg_tpl not in matriz:
                matriz[pkg_tpl] = _normalizar_entrada_paquete(pkg_tpl, {
                    'paquete': pkg_tpl,
                    'categoria': meta_tpl.get('CATEGORIA') or 'SAAS',
                    'columna_ure': meta_tpl.get('COLUMNA_URE') or '',
                    'nombre_comercial': meta_tpl.get('NOMBRE_PAQUETE') or f"Paquete {pkg_tpl.replace('-', ' ').replace('_', ' ').title()}",
                    'descripcion': meta_tpl.get('DESCRIPCION') or f"Paquete operativo Plug & Play {pkg_tpl}.",
                    'icono': meta_tpl.get('ICONO') or '🧩',
                    'badge_class': meta_tpl.get('BADGE_CLASS') or ''
                })

            sub_extra_tpl = []
            if meta_tpl.get('SUBMODULO'):
                sub_extra_tpl.append(str(meta_tpl['SUBMODULO']).strip().lower())

            matriz[pkg_tpl] = _fusionar_config_paquete(matriz[pkg_tpl], {
                'paquete': pkg_tpl,
                'archivos_frontend': [nombre_html],
                'submodulos_incluidos': sub_extra_tpl
            })

    app_obj.config['MATRIZ_MAESTRA'] = matriz
    return matriz


# ==============================================================================
# GOBERNANZA TRANSVERSAL CSRF Y ESCUDO MULTI-PESTAÑA SAME-ORIGIN (LEY 4)
# ==============================================================================
def _sesion_bqa_vigente():
    """
    Valida si la sesión autenticada en el navegador continúa vigente conforme
    al corte diario de cambio de turno BQA-ONE (04:00:00 a.m. hora Colombia UTC-5).
    """
    if 'usuario_id' not in session:
        return False

    login_time = session.get('login_time')
    if not login_time:
        return False

    ahora_utc = datetime.now(timezone.utc)
    ahora_colombia = ahora_utc - timedelta(hours=5)
    corte_hoy = ahora_colombia.replace(hour=4, minute=0, second=0, microsecond=0)
    if ahora_colombia >= corte_hoy:
        limite_corte_ts = corte_hoy.timestamp()
    else:
        limite_corte_ts = (corte_hoy - timedelta(days=1)).timestamp()

    try:
        return float(login_time) >= limite_corte_ts
    except (TypeError, ValueError):
        return False


def _es_peticion_asincrona_o_json():
    """
    Detecta de forma determinista si la petición proviene de `fetch` (JSON o FormData),
    `XMLHttpRequest` / AJAX o endpoints `/api/...`, diferenciándola de navegaciones
    documentales nativas (`<form>` HTML tradicional).
    """
    if request.is_json:
        return True
    if 'X-CSRFToken' in request.headers or 'X-CSRF-Token' in request.headers:
        return True
    if request.headers.get('X-Requested-With') == 'XMLHttpRequest':
        return True

    sec_mode = str(request.headers.get('Sec-Fetch-Mode') or '').strip().lower()
    sec_dest = str(request.headers.get('Sec-Fetch-Dest') or '').strip().lower()
    if sec_mode in ('cors', 'same-origin', 'no-cors') and sec_dest != 'document':
        return True

    if request.path.startswith('/api/'):
        return True

    accept_hdr = str(request.headers.get('Accept') or '').lower()
    if 'application/json' in accept_hdr and 'text/html' not in accept_hdr:
        return True

    return False


def _obtener_script_escudo_csrf_global():
    """
    Retorna el micro-escudo JavaScript transversal inyectado en todas las vistas HTML
    de BQA-ONE para sincronizar automáticamente tokens CSRF entre pestañas Same-Origin
    y reintentar transparentemente una sola vez si una rotación de sesión desfasó el DOM.
    """
    return """<script id="bqa-csrf-shield">
(function(){
  if (window.__BQA_CSRF_SHIELD__) return;
  window.__BQA_CSRF_SHIELD__ = true;

  var bc = null;
  try {
    if (typeof BroadcastChannel !== 'undefined') {
      bc = new BroadcastChannel('bqa_csrf_sync');
    }
  } catch (e) {}

  function leerTokenDom() {
    var el = document.getElementById('csrf_token_global')
      || document.getElementById('csrf_token')
      || document.querySelector('input[name="csrf_token"]')
      || document.querySelector('meta[name="csrf-token"]');
    if (!el) return window.__BQA_CSRF_TOKEN__ || '';
    var val = (el.tagName === 'META') ? el.getAttribute('content') : el.value;
    return (val && String(val).trim()) || window.__BQA_CSRF_TOKEN__ || '';
  }

  function aplicarTokenDom(nuevoToken, propagar) {
    var tok = String(nuevoToken || '').trim();
    if (!tok) return;
    var cambio = (window.__BQA_CSRF_TOKEN__ !== tok);
    window.__BQA_CSRF_TOKEN__ = tok;

    var ids = ['csrf_token_global', 'csrf_token'];
    for (var i = 0; i < ids.length; i++) {
      var byId = document.getElementById(ids[i]);
      if (byId && byId.value !== tok) byId.value = tok;
    }
    var inputs = document.querySelectorAll('input[name="csrf_token"]');
    for (var j = 0; j < inputs.length; j++) {
      if (inputs[j].value !== tok) inputs[j].value = tok;
    }
    var metas = document.querySelectorAll('meta[name="csrf-token"]');
    for (var k = 0; k < metas.length; k++) {
      if (metas[k].getAttribute('content') !== tok) metas[k].setAttribute('content', tok);
    }

    if (propagar && cambio && bc) {
      try { bc.postMessage({ type: 'BQA_CSRF_UPDATE', token: tok }); } catch (e) {}
    }
  }

  window.__BQA_SYNC_CSRF__ = function(tok) { aplicarTokenDom(tok, true); };
  window.__BQA_CSRF_TOKEN__ = leerTokenDom();

  if (bc) {
    bc.onmessage = function(ev) {
      if (ev && ev.data && ev.data.type === 'BQA_CSRF_UPDATE' && ev.data.token) {
        aplicarTokenDom(ev.data.token, false);
      }
    };
  }

  function esMismoOrigen(input) {
    try {
      var raw = (typeof input === 'string') ? input : (input && input.url ? input.url : String(input));
      var u = new URL(raw, window.location.origin);
      return u.origin === window.location.origin;
    } catch (e) {
      return false;
    }
  }

  function actualizarPayloadYHeaders(initObj, tok) {
    var opts = {};
    if (initObj && typeof initObj === 'object') {
      for (var key in initObj) {
        if (Object.prototype.hasOwnProperty.call(initObj, key)) {
          opts[key] = initObj[key];
        }
      }
    }
    var hdrs = new Headers(opts.headers || {});
    hdrs.set('X-CSRFToken', tok);
    opts.headers = hdrs;

    if (typeof FormData !== 'undefined' && opts.body instanceof FormData) {
      if (opts.body.has('csrf_token')) {
        opts.body.set('csrf_token', tok);
      }
    } else if (typeof URLSearchParams !== 'undefined' && opts.body instanceof URLSearchParams) {
      if (opts.body.has('csrf_token')) {
        opts.body.set('csrf_token', tok);
      }
    }
    return opts;
  }

  document.addEventListener('submit', function(ev) {
    var form = ev.target;
    if (!form || !form.tagName || form.tagName.toUpperCase() !== 'FORM') return;
    var actionAttr = form.getAttribute('action') || window.location.href;
    if (!esMismoOrigen(actionAttr)) return;
    var tok = leerTokenDom();
    if (!tok) return;
    var campos = form.querySelectorAll('input[name="csrf_token"]');
    for (var i = 0; i < campos.length; i++) {
      campos[i].value = tok;
    }
  }, true);

  if (typeof window.fetch === 'function') {
    var origFetch = window.fetch;
    window.fetch = function(input, init) {
      if (!esMismoOrigen(input)) {
        return origFetch.apply(this, arguments);
      }

      var metodo = ((init && init.method) || (input && input.method) || 'GET').toUpperCase();
      var esMutacion = (metodo === 'POST' || metodo === 'PUT' || metodo === 'PATCH' || metodo === 'DELETE');
      var tokActual = leerTokenDom();
      var reqInit = init;

      if (esMutacion && tokActual && !(typeof Request !== 'undefined' && input instanceof Request && !init)) {
        reqInit = actualizarPayloadYHeaders(init, tokActual);
      }

      return origFetch.call(this, input, reqInit).then(function(res) {
        var hdrTok = res.headers && res.headers.get('X-CSRF-Token');
        if (hdrTok) {
          aplicarTokenDom(hdrTok, true);
        }

        var debeReintentar = (
          esMutacion
          && res.status === 400
          && res.headers
          && res.headers.get('X-BQA-CSRF-Retry') === '1'
          && hdrTok
          && !(init && init._bqaCsrfRetried)
          && !(typeof Request !== 'undefined' && input instanceof Request && !init)
        );

        if (debeReintentar) {
          var retryInit = actualizarPayloadYHeaders(init, hdrTok);
          retryInit._bqaCsrfRetried = true;
          return origFetch.call(window, input, retryInit).then(function(resRetry) {
            var tok2 = resRetry.headers && resRetry.headers.get('X-CSRF-Token');
            if (tok2) aplicarTokenDom(tok2, true);
            return resRetry;
          });
        }

        return res;
      });
    };
  }
})();
</script>"""


def create_app():
    """
    Factory principal de la aplicación Flask BQA-ONE.
    Registra de manera segura los módulos corporativos obligatorios, los paquetes SaaS
    Plug & Play y los paquetes de Servicios de Gestión Energética (URE-GLP), e inicializa
    dinámicamente el catálogo de paquetes en app.config['MATRIZ_MAESTRA'].
    """
    cfg_bd = obtener_config_bd_entorno(cargar_env=True)

    app = Flask(__name__)

    # ==========================
    # CONFIGURACIÓN BÁSICA, CICLO DE VIDA CSRF Y MATRIZ MAESTRA EN app.config (LEYES 2 Y 4)
    # ==========================
    app.config['SECRET_KEY'] = os.environ.get('SECRET_KEY', 'cambia-esta-clave-en-produccion')
    app.config['WTF_CSRF_ENABLED'] = True
    app.config['WTF_CSRF_TIME_LIMIT'] = None
    app.config['WTF_CSRF_HEADERS'] = ['X-CSRFToken', 'X-CSRF-Token']
    app.config['MATRIZ_MAESTRA'] = _construir_matriz_maestra_paquetes()

    # ==========================
    # ENTORNO Y CREDENCIALES UNIFICADAS DESDE .env / os.environ (LEY 2)
    # ==========================
    app.config['BQA_ENTORNO'] = cfg_bd['entorno']
    app.config['EN_PYTHONANYWHERE'] = cfg_bd['en_pythonanywhere']
    app.config['MYSQL_HOST'] = cfg_bd['host']
    app.config['MYSQL_USER'] = cfg_bd['user']
    app.config['MYSQL_PASSWORD'] = cfg_bd['password']
    app.config['MYSQL_DB'] = cfg_bd['db']
    app.config['MYSQL_PORT'] = cfg_bd['port']

    print(
        f"DEBUG ENTORNO = {cfg_bd['entorno'].upper()} "
        f"| HOST = {cfg_bd['host']} "
        f"| DB = {cfg_bd['db']} "
        f"| USER = {cfg_bd['user']}"
    )

    # INICIALIZAR EXTENSIONES
    mysql.init_app(app)
    bcrypt.init_app(app)
    login_manager.init_app(app)
    csrf.init_app(app)

    # Configuración Login
    login_manager.login_view = 'index'
    login_manager.login_message = "Por favor inicie sesión."

    # =========================================================
    #  GOBERNANZA GLOBAL DE RESPUESTAS Y MANEJADOR JSON CSRF (LEY 4)
    # =========================================================
    @app.after_request
    def _sincronizar_csrf_y_escudo_global(response):
        ruta_req = request.path or ''
        es_recurso_estatico = (
            request.endpoint == 'static'
            or ruta_req.startswith('/static/')
            or ruta_req == '/sw.js'
        )
        if es_recurso_estatico:
            return response

        # Emitir token CSRF vigente en cabecera Same-Origin para sesiones activas y vista de login
        try:
            if _sesion_bqa_vigente() or (request.method == 'GET' and ruta_req in ('/', '/login')):
                response.headers['X-CSRF-Token'] = generate_csrf()
        except Exception:
            pass

        # Inyectar escudo transversal de sincronización CSRF en todas las vistas HTML de BQA-ONE
        if (
            not response.direct_passthrough
            and response.status_code == 200
            and response.mimetype == 'text/html'
            and 'Content-Encoding' not in response.headers
        ):
            try:
                cuerpo_html = response.get_data(as_text=True)
                if 'id="bqa-csrf-shield"' not in cuerpo_html:
                    pos_cierre = cuerpo_html.lower().rfind('</body>')
                    if pos_cierre != -1:
                        escudo_js = _obtener_script_escudo_csrf_global()
                        cuerpo_actualizado = (
                            cuerpo_html[:pos_cierre]
                            + escudo_js
                            + "\n"
                            + cuerpo_html[pos_cierre:]
                        )
                        response.set_data(cuerpo_actualizado)
            except Exception as e_inj:
                print(f"[CSRF_SHIELD] Aviso inyectando escudo HTML: {e_inj}")

        return response

    @app.errorhandler(CSRFError)
    def _manejar_error_csrf_corporativo(err):
        es_async = _es_peticion_asincrona_o_json()
        sesion_activa = _sesion_bqa_vigente()

        if sesion_activa:
            nuevo_token = generate_csrf()
            if es_async:
                resp = jsonify(
                    success=False,
                    csrf_error=True,
                    csrf_renovado=True,
                    csrf_token=nuevo_token,
                    message=(
                        "El token de seguridad de esta pestaña estaba desactualizado frente a su sesión activa. "
                        "Se ha sincronizado automáticamente; por favor confirme la operación nuevamente."
                    )
                )
                resp.status_code = 400
                resp.headers['X-BQA-CSRF-Retry'] = '1'
                resp.headers['X-CSRF-Token'] = nuevo_token
                resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
                return resp

            flash(
                'El token de seguridad del formulario se sincronizó con su sesión activa. Por favor intente nuevamente.',
                'warning'
            )
            return redirect(request.referrer or url_for('panel_principal'))

        # Si la sesión ya caducó (ej. corte 04:00 a.m. o cierre de sesión en otra pestaña)
        if 'usuario_id' in session:
            session.clear()

        if es_async:
            resp_exp = jsonify(
                success=False,
                session_expired=True,
                csrf_error=True,
                message="Su sesión ha expirado o fue cerrada en otra pestaña. Por favor inicie sesión nuevamente."
            )
            resp_exp.status_code = 401
            resp_exp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
            return resp_exp

        flash('Su sesión expiró o el formulario caducó. Por favor inicie sesión nuevamente.', 'warning')
        return redirect(url_for('index'))

    # =========================================================
    #  REGISTRO DE BLUEPRINTS ACTIVOS (Estructura Plug & Play)
    # =========================================================

    # ---------------------------------------------------------
    #  GRUPO A1: NÚCLEO CORPORATIVO OBLIGATORIO (901811727 + HUB OPERACIONES)
    # ---------------------------------------------------------
    blueprints_nucleo_obligatorio = [
        ('bp_901811727_main', 'bp_main'),
        ('bp_901811727_admin', 'bp_admin'),
        ('bp_901811727_energia_glp', 'bp_energia_glp'),
        ('bp_901811727_audit', 'bp_audit'),
        ('B_bp_hub_gerencia_baquia', 'B_bp_hub_gerencia_baquia'),
        ('B_bp_hub_webmaster_baqone', 'B_bp_hub_webmaster_baqone'),
        ('B_bp_hub_gestion_energetica', 'B_bp_hub_gestion_energetica'),
        ('B_bp_hub_administracion_baquia', 'B_bp_hub_administracion_baquia'),
        ('B_bp_hub_operaciones', 'bp_hub_operaciones'),
    ]
    for mod_stem, attr_bp in blueprints_nucleo_obligatorio:
        _registrar_blueprint_seguro(app, mod_stem, attr_bp, obligatorio=True)

    # ---------------------------------------------------------
    #  GRUPO A2, B Y C: PAQUETES SAAS, SERVICIO GESTIÓN ENERGÉTICA (URE-GLP) Y BÁSCULA
    # ---------------------------------------------------------
    blueprints_plug_and_play = [
        # --- Paquete Servicio Gestión Energética (URE-GLP + Avícola PWA) y Báscula ---
        ('A_bp_pwa_Avicola', 'gestionavicola_bp'),
        ('B_bp_operador_glp', 'bp_operador_glp'),
        ('B_bp_supervisorgas', 'bp_supervisorgas'),
        ('B_bp_pesaje_carga_avicola', 'bp_gestion_carga'),

        # --- Hubs Compatibles y Paquete WMS (Controlador, Operador y Verificador de Bodegas) ---
        ('B_bp_hub_bodegas', 'bp_hub_bodegas'),
        ('B_bp_controlador_bodegas', 'bp_bodegas'),
        ('B_bp_operador_bodegas', 'bp_oper_bodegas'),
        ('B_bp_verificador_bodegas', 'bp_verificador_bodegas'),

        # --- Paquete FLOTA-CARGA (Flota + Herramientas + PESV + Mantenimiento Flota) ---
        ('B_bp_controlador_flotacarga', 'bp_gestorflota'),
        ('B_bp_validacion_terceros_carga', 'bp_validacion_terceros_carga'),
        ('C_bp_modulo_mantenimiento_flota', 'bp_modulo_mantenimiento_flota'),
        ('C_bp_hub_herramientas_flotacarga', ('bp_hub_herramientas_flotacarga', 'bp_hub_herramientas_flota')),
        ('B_bp_flotacarga_flota', 'bp_flotacarga_flota'),
        ('B_bp_flotacarga_operativa', 'bp_flotacarga_operativa'),
        ('B_bp_controlador_pesv', 'bp_controlador_pesv'),
        ('C_bp_auditorias_PESV', 'bp_auditorias_pesv'),
        ('B_bp_operador_flotacarga', 'bp_flotacarga'),
        ('C_bp_combustible_flota', 'bp_combustible_flota'),
        ('C_bp_preoperacional', 'bp_preoperacional'),

        # --- Paquete MANTENIMIENTO (Controlador y Operador de Activos) ---
        ('B_bp_controlador_mantenimiento', 'bp_controlador_mantenimiento'),
        ('B_bp_operador_mantenimiento', 'bp_operador_mantenimiento'),
    ]
    for mod_stem, attr_bp in blueprints_plug_and_play:
        _registrar_blueprint_seguro(app, mod_stem, attr_bp, obligatorio=False)

    # ---------------------------------------------------------
    #  GRUPO D: AUTODESCUBRIMIENTO PLUG & PLAY DE NUEVOS PAQUETES Y ARCHIVOS
    # ---------------------------------------------------------
    sincronizar_matriz_maestra_dinamica(app, registrar_blueprints=True)

    return app


@login_manager.user_loader
def load_user(user_id):
    if not user_id:
        return None

    empresa_id = session.get('empresa_id') or session.get('nit')
    if not empresa_id:
        return None

    cur = None
    try:
        cur = mysql.connection.cursor()
        cur.execute(
            "SELECT id, nombre, cedula, perfil, empresa_id "
            "FROM usuarios WHERE id = %s AND empresa_id = %s LIMIT 1",
            (user_id, empresa_id)
        )
        user_data = cur.fetchone()
    except Exception as e:
        print(f"Error load_user: {e}")
        return None
    finally:
        if cur:
            cur.close()

    if user_data:
        if isinstance(user_data, dict):
            uid = user_data.get('id')
            nombre = user_data.get('nombre')
            cedula = user_data.get('cedula')
            perfil_raw = str(user_data.get('perfil') or '').strip().lower()
            emp_id = user_data.get('empresa_id')
        else:
            uid = user_data[0]
            nombre = user_data[1]
            cedula = user_data[2]
            perfil_raw = str(user_data[3] or '').strip().lower()
            emp_id = user_data[4]

        tipo_usr = 'webmaster' if str(emp_id).strip() == '901811727' else 'cliente'
        clase_usr = (
            'admin'
            if any(k in perfil_raw for k in ('admin', 'controlador', 'gestor', 'supervisor', 'webmaster', 'gerente'))
            else 'op'
        )

        from app.models import Usuario
        return Usuario(
            uid,
            nombre,
            cedula,
            tipo_usr,
            clase_usr,
            perfil_raw,
            emp_id
        )
    return None