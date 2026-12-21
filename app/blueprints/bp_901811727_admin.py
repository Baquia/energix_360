# MÓDULO: WEBMASTER_ADMIN | SUBMÓDULO: ADMIN_SISTEMA | CONDICIÓN: OBLIGATORIO | TIPO: 1
# app/blueprints/bp_901811727_admin.py
import os
import re
import math
import json
import time
import base64
import zipfile
from datetime import datetime, date, time as dt_time, timedelta
from decimal import Decimal
from functools import wraps

import MySQLdb
import MySQLdb.cursors
from flask import Blueprint, request, jsonify, session, current_app, send_from_directory
from app import mysql, bcrypt
from app.utils import (
    login_required_custom,
    parsear_json_lista,
    obtener_matriz_maestra_activa,
    normalizar_clave_paquete,
    obtener_categoria_paquete,
    clasificar_paquetes_por_categoria,
    obtener_columnas_ure_paquetes,
    normalizar_clave_controlador,
    resolver_descriptor_perfil_matriz,
    normalizar_nombre_perfil,
    registrar_operacion_ley8,
    registrar_auditoria
)

bp_admin = Blueprint('bp_901811727_admin', __name__)


@bp_admin.after_request
def _aplicar_no_cache_admin(response):
    """Garantiza respuestas administrativas frescas sin caché intermedia (Ley 5)."""
    content_type = response.headers.get('Content-Type', '')
    if 'application/json' in content_type:
        response.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        response.headers['Pragma'] = 'no-cache'
        response.headers['Expires'] = '0'
    return response


# ==============================================================================
# GOBERNANZA MULTI-TENANT Y AUTORIZACIÓN CORPORATIVA (LEYES 1, 2 Y 3)
# ==============================================================================
def _es_error_concurrencia_mysql(exc):
    """Detecta errores transitorios InnoDB 1213 (Deadlock) y 1205 (Lock wait timeout)."""
    if isinstance(exc, MySQLdb.OperationalError) and exc.args and exc.args[0] in (1213, 1205):
        return True
    texto = str(exc).lower()
    return ('1213' in texto) or ('1205' in texto) or ('deadlock' in texto) or ('lock wait timeout' in texto)


def _es_admin_corporativo():
    """
    Valida si la sesión activa pertenece al Super-Tenant Corporativo (901811727 - Baquía-EMS SAS)
    con un perfil administrativo autorizado (Ley 1).
    """
    session_emp = str(session.get('empresa_id') or session.get('nit') or '').strip()
    tipo_emp = str(session.get('tipo_empresa') or '').strip().lower()
    perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()

    roles_corporativos = {
        'gerente_bqa',
        'webmaster',
        'webmaster_admin',
        'webmaster_baqone',
        'admin_general'
    }

    return (
        (session_emp == '901811727' or 'webmaster' in tipo_emp)
        and (perfil in roles_corporativos or 'webmaster' in perfil)
    )


def _es_admin_inquilino():
    """
    Valida dinámicamente si el usuario autenticado posee rol administrativo o de
    controlador dentro de su propio inquilino (incluyendo cualquier nuevo paquete
    incorporado en MATRIZ_MAESTRA).
    """
    if _es_admin_corporativo():
        return True

    perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()
    if perfil in {
        'admin_general',
        'administrador_operaciones',
        'controlador_flotacarga',
        'gestor_flotacarga',
        'controlador_bodegas',
        'controlador_logistica',
        'controlador_mantenimiento',
        'controlador_glp',
        'supervisor_gas'
    }:
        return True

    descriptor = resolver_descriptor_perfil_matriz(perfil)
    if descriptor and str(descriptor.get('rol_base') or '').strip().lower() in ('controlador', 'administrador'):
        return True

    return False


def admin_corporativo_required(f):
    """Restringe operaciones globales multi-inquilino exclusivamente al Super-Tenant 901811727."""
    @wraps(f)
    def decorated_function(*args, **kwargs):
        if not _es_admin_corporativo():
            return jsonify(
                success=False,
                message="Acceso denegado: Se requieren privilegios de Administración Corporativa BQA-ONE."
            ), 403
        return f(*args, **kwargs)
    return decorated_function


def admin_entidad_required(f):
    """Exige perfil administrativo (corporativo o de inquilino confinado a su propio NIT)."""
    @wraps(f)
    def decorated_function(*args, **kwargs):
        if not _es_admin_inquilino():
            return jsonify(
                success=False,
                message="Acceso denegado: No cuenta con permisos administrativos para esta operación."
            ), 403
        return f(*args, **kwargs)
    return decorated_function


def _resolver_empresa_objetivo_admin(empresa_solicitada=None):
    """
    Resuelve el NIT/ID de empresa aplicable garantizando aislamiento Multi-Tenant estricto (Ley 1):
    - Admin Corporativo (901811727): puede operar sobre el NIT solicitado o sobre su sesión.
    - Admin de Inquilino: queda estrictamente confinado a su propio session['empresa_id'].
    """
    session_emp = str(session.get('empresa_id') or session.get('nit') or '').strip()
    req_emp = str(empresa_solicitada or '').strip()

    if _es_admin_corporativo():
        return (req_emp if req_emp else session_emp), True
    return session_emp, False


def _proveedores_tiene_id_empresa(cur):
    """Verifica y cachea en current_app.config si la tabla proveedores posee columna id_empresa (Ley 2)."""
    if 'ADMIN_PROVEEDORES_TIENE_ID_EMPRESA' in current_app.config:
        return current_app.config['ADMIN_PROVEEDORES_TIENE_ID_EMPRESA']
    try:
        cur.execute("SHOW COLUMNS FROM proveedores LIKE 'id_empresa'")
        existe = bool(cur.fetchone())
    except Exception:
        existe = False
    current_app.config['ADMIN_PROVEEDORES_TIENE_ID_EMPRESA'] = existe
    return existe


def _empresas_tiene_columna_ure_glp(cur):
    """Verifica y cachea en current_app.config si la tabla `empresas` posee la columna `URE_GLP` (Ley 2)."""
    if 'ADMIN_EMPRESAS_TIENE_URE_GLP' in current_app.config:
        return current_app.config['ADMIN_EMPRESAS_TIENE_URE_GLP']
    try:
        cur.execute("SHOW COLUMNS FROM empresas LIKE 'URE_GLP'")
        existe = bool(cur.fetchone())
    except Exception:
        existe = False
    current_app.config['ADMIN_EMPRESAS_TIENE_URE_GLP'] = existe
    return existe


def _empresa_tiene_servicio_energetico_en_bd(cur, nit_empresa, matriz=None):
    """
    Determina en base de datos si el inquilino `nit_empresa` tiene activo el servicio
    de Gestión Energética (columna `URE_GLP = 1` o paquete `URE-GLP` / `SERVICIO_ENERGETICO`
    en `modulos_empresas_autorizadas` o `empresas.submodulos_activos`).
    """
    nit_str = str(nit_empresa or '').strip()
    if not nit_str:
        return False

    catalogo = matriz if isinstance(matriz, dict) else _obtener_matriz_activa()
    tiene_ure = _empresas_tiene_columna_ure_glp(cur)

    if tiene_ure:
        cur.execute(
            "SELECT URE_GLP, submodulos_activos FROM empresas WHERE nit = %s LIMIT 1",
            (nit_str,)
        )
    else:
        cur.execute(
            "SELECT submodulos_activos FROM empresas WHERE nit = %s LIMIT 1",
            (nit_str,)
        )
    row_emp = cur.fetchone()
    if not row_emp:
        return False

    ure_val = row_emp.get('URE_GLP') if (isinstance(row_emp, dict) and tiene_ure) else (
        row_emp[0] if (not isinstance(row_emp, dict) and tiene_ure) else 0
    )
    if ure_val in (1, True, '1'):
        return True

    raw_sub = row_emp.get('submodulos_activos') if isinstance(row_emp, dict) else (
        row_emp[1] if tiene_ure else row_emp[0]
    )
    for item in parsear_json_lista(raw_sub):
        pkg = _resolver_paquete_desde_item(item, catalogo)
        if pkg and obtener_categoria_paquete(pkg, matriz=catalogo) == 'SERVICIO_ENERGETICO':
            return True

    cur.execute(
        "SELECT modulo FROM modulos_empresas_autorizadas WHERE id_empresa = %s AND estatus = 'activo'",
        (nit_str,)
    )
    for r_m in (cur.fetchall() or []):
        m_val = r_m.get('modulo') if isinstance(r_m, dict) else r_m[0]
        pkg_m = _resolver_paquete_desde_item(m_val, catalogo)
        if pkg_m and obtener_categoria_paquete(pkg_m, matriz=catalogo) == 'SERVICIO_ENERGETICO':
            return True

    return False


# ==============================================================================
# MOTOR DE BACKUP AUTOMÁTICO Y PURGA INTEGRAL MULTI-TABLA (LEYES 1, 5 Y 8)
# ==============================================================================
def _directorio_backups_empresas():
    """Retorna y garantiza la existencia del directorio de backups de empresas eliminadas."""
    ruta_dir = os.path.join(current_app.root_path, 'backups_empresas_eliminadas')
    os.makedirs(ruta_dir, exist_ok=True)
    return ruta_dir


def _formatear_timedelta_sql(td):
    """
    Convierte un objeto `datetime.timedelta` (retornado por MySQLdb para columnas `TIME`,
    incluyendo valores >= 24h, negativos o con microsegundos) al literal canónico MySQL
    `[-]HH:MM:SS[.ffffff]`.
    """
    total_us = (int(td.days) * 86400 + int(td.seconds)) * 1_000_000 + int(td.microseconds)
    signo = "-" if total_us < 0 else ""
    total_us = abs(total_us)
    total_seg, us = divmod(total_us, 1_000_000)
    horas, resto = divmod(total_seg, 3600)
    minutos, segundos = divmod(resto, 60)
    if us:
        return f"{signo}{horas:02d}:{minutos:02d}:{segundos:02d}.{us:06d}"
    return f"{signo}{horas:02d}:{minutos:02d}:{segundos:02d}"


def _serializar_valor_json_backup(valor):
    """
    Normaliza de forma determinista cualquier tipo SQL/Python (`datetime`, `date`,
    `time`, `timedelta`, `Decimal`, `bytes`/`bytearray`/`memoryview`, `set`, `UUID`,
    listas y diccionarios anidados) para exportación JSON 100% libre de errores.
    """
    if valor is None or isinstance(valor, (bool, int, str)):
        return valor
    if isinstance(valor, float):
        return valor if math.isfinite(valor) else None
    if isinstance(valor, Decimal):
        return float(valor) if valor.is_finite() else None
    if isinstance(valor, datetime):
        return valor.isoformat(sep=' ')
    if isinstance(valor, date):
        return valor.isoformat()
    if isinstance(valor, dt_time):
        return valor.strftime('%H:%M:%S.%f') if valor.microsecond else valor.strftime('%H:%M:%S')
    if isinstance(valor, timedelta):
        return _formatear_timedelta_sql(valor)
    if isinstance(valor, (bytes, bytearray, memoryview)):
        raw = bytes(valor)
        try:
            return raw.decode('utf-8')
        except Exception:
            return f"base64:{base64.b64encode(raw).decode('ascii')}"
    if isinstance(valor, (set, frozenset)):
        return [_serializar_valor_json_backup(v) for v in sorted(valor, key=str)]
    if isinstance(valor, (list, tuple)):
        return [_serializar_valor_json_backup(v) for v in valor]
    if isinstance(valor, dict):
        return {str(k): _serializar_valor_json_backup(v) for k, v in valor.items()}
    return str(valor)


def _escapar_valor_sql(valor):
    """
    Formatea cualquier valor SQL/Python como literal SQL válido y seguro para las
    sentencias `INSERT` del archivo `.sql` incluido en el backup `.zip`.
    """
    if valor is None:
        return "NULL"
    if isinstance(valor, bool):
        return "1" if valor else "0"
    if isinstance(valor, int):
        return str(valor)
    if isinstance(valor, float):
        return str(valor) if math.isfinite(valor) else "NULL"
    if isinstance(valor, Decimal):
        return str(valor) if valor.is_finite() else "NULL"
    if isinstance(valor, datetime):
        return f"'{valor.isoformat(sep=' ')}'"
    if isinstance(valor, date):
        return f"'{valor.isoformat()}'"
    if isinstance(valor, dt_time):
        txt_time = valor.strftime('%H:%M:%S.%f') if valor.microsecond else valor.strftime('%H:%M:%S')
        return f"'{txt_time}'"
    if isinstance(valor, timedelta):
        return f"'{_formatear_timedelta_sql(valor)}'"
    if isinstance(valor, (bytes, bytearray, memoryview)):
        return f"X'{bytes(valor).hex()}'"

    if isinstance(valor, (set, frozenset)):
        texto = ",".join(str(v) for v in sorted(valor, key=str))
    elif isinstance(valor, (dict, list, tuple)):
        texto = json.dumps(valor, ensure_ascii=False, default=_serializar_valor_json_backup)
    else:
        texto = str(valor)

    texto = (
        texto.replace("\\", "\\\\")
        .replace("'", "\\'")
        .replace("\0", "\\0")
        .replace("\n", "\\n")
        .replace("\r", "\\r")
        .replace("\x1a", "\\Z")
    )
    return f"'{texto}'"


def _descubrir_tablas_inquilino_ordenadas(cur, nit_objetivo):
    """
    Consulta dinámicamente INFORMATION_SCHEMA sobre la base de datos activa para descubrir:
      1. Todas las tablas base que almacenen registros por inquilino (`id_empresa`,
         `empresa_id` o `nit`), validando compatibilidad de tipo de dato cuando el NIT
         sea alfanumérico.
      2. Tablas hijas indirectas vinculadas mediante llave foránea simple a una tabla
         del inquilino (ej. tablas de detalle/ítems sin columna `id_empresa` propia).
    Excluye estrictamente las tablas globales de auditoría (`registro_operaciones_bqa_one`,
    `audit_log`) para preservar la trazabilidad histórica exigida por la Ley 8.
    Retorna una lista de descriptores ordenados topológicamente (hijas primero, padres después,
    cerrando siempre con `modulos_empresas_autorizadas`, `usuarios`, `perfiles` y `empresas`).
    """
    tablas_auditoria_protegidas = {'registro_operaciones_bqa_one', 'audit_log'}
    prioridad_columnas = ('id_empresa', 'empresa_id', 'nit')
    tipos_numericos = {
        'int', 'bigint', 'mediumint', 'smallint', 'tinyint',
        'decimal', 'numeric', 'float', 'double'
    }
    es_nit_numerico = bool(re.fullmatch(r'-?\d+', str(nit_objetivo or '').strip()))

    cur.execute("""
        SELECT TABLE_NAME
        FROM INFORMATION_SCHEMA.TABLES
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_TYPE = 'BASE TABLE'
    """)
    tablas_base_bd = {
        str(r['TABLE_NAME'] if isinstance(r, dict) else r[0]).strip()
        for r in (cur.fetchall() or [])
        if (r['TABLE_NAME'] if isinstance(r, dict) else r[0])
    }

    cur.execute("""
        SELECT c.TABLE_NAME, c.COLUMN_NAME, c.DATA_TYPE
        FROM INFORMATION_SCHEMA.COLUMNS c
        INNER JOIN INFORMATION_SCHEMA.TABLES t
          ON t.TABLE_SCHEMA = c.TABLE_SCHEMA
         AND t.TABLE_NAME = c.TABLE_NAME
        WHERE c.TABLE_SCHEMA = DATABASE()
          AND t.TABLE_TYPE = 'BASE TABLE'
          AND c.COLUMN_NAME IN ('id_empresa', 'empresa_id', 'nit')
    """)
    filas_cols = cur.fetchall() or []

    mapa_tabla_col = {}
    for row in filas_cols:
        t_nom = str(row['TABLE_NAME'] if isinstance(row, dict) else row[0]).strip()
        c_nom = str(row['COLUMN_NAME'] if isinstance(row, dict) else row[1]).strip()
        d_typ = str((row['DATA_TYPE'] if isinstance(row, dict) else row[2]) or '').strip().lower()

        if not t_nom or t_nom.lower() in tablas_auditoria_protegidas:
            continue
        if d_typ in tipos_numericos and not es_nit_numerico:
            continue

        if t_nom not in mapa_tabla_col:
            mapa_tabla_col[t_nom] = c_nom
        else:
            actual = mapa_tabla_col[t_nom]
            if prioridad_columnas.index(c_nom) < prioridad_columnas.index(actual):
                mapa_tabla_col[t_nom] = c_nom

    cur.execute("""
        SELECT CONSTRAINT_NAME,
               TABLE_NAME AS child_table,
               COLUMN_NAME AS child_column,
               REFERENCED_TABLE_NAME AS parent_table,
               REFERENCED_COLUMN_NAME AS parent_column
        FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE
        WHERE TABLE_SCHEMA = DATABASE()
          AND REFERENCED_TABLE_NAME IS NOT NULL
          AND (REFERENCED_TABLE_SCHEMA = DATABASE() OR REFERENCED_TABLE_SCHEMA IS NULL)
    """)
    filas_fk = cur.fetchall() or []

    fks_por_constraint = {}
    for fk in filas_fk:
        c_name = str(fk['CONSTRAINT_NAME'] if isinstance(fk, dict) else fk[0]).strip()
        hija = str(fk['child_table'] if isinstance(fk, dict) else fk[1]).strip()
        col_hija = str(fk['child_column'] if isinstance(fk, dict) else fk[2]).strip()
        padre = str(fk['parent_table'] if isinstance(fk, dict) else fk[3]).strip()
        col_padre = str(fk['parent_column'] if isinstance(fk, dict) else fk[4]).strip()
        if not hija or not padre:
            continue
        fks_por_constraint.setdefault((hija, c_name), []).append((col_hija, padre, col_padre))

    descriptores = {
        t_nom: {
            'tabla': t_nom,
            'modo': 'directo',
            'columna_tenant': col_t
        }
        for t_nom, col_t in mapa_tabla_col.items()
    }

    for (hija, _), lista_cols_fk in sorted(fks_por_constraint.items()):
        if (
            len(lista_cols_fk) != 1
            or hija not in tablas_base_bd
            or hija.lower() in tablas_auditoria_protegidas
            or hija in descriptores
        ):
            continue
        col_hija, padre, col_padre = lista_cols_fk[0]
        if padre in mapa_tabla_col and padre != hija:
            descriptores[hija] = {
                'tabla': hija,
                'modo': 'fk_hijo',
                'columna_hija': col_hija,
                'tabla_padre': padre,
                'columna_padre': col_padre,
                'columna_tenant_padre': mapa_tabla_col[padre]
            }

    dependencias = {t: set() for t in descriptores.keys()}
    for (hija, _), lista_cols_fk in fks_por_constraint.items():
        for _, padre, _ in lista_cols_fk:
            if hija in dependencias and padre in dependencias and hija != padre:
                dependencias[padre].add(hija)

    visitadas = set()
    en_proceso = set()
    orden_topo = []

    def _visitar(tabla):
        if tabla in visitadas or tabla in en_proceso:
            return
        en_proceso.add(tabla)
        for hija in sorted(dependencias.get(tabla, set())):
            _visitar(hija)
        en_proceso.discard(tabla)
        visitadas.add(tabla)
        orden_topo.append(tabla)

    for tbl in sorted(descriptores.keys()):
        _visitar(tbl)

    cola_final = ['modulos_empresas_autorizadas', 'usuarios', 'perfiles', 'empresas']
    principales = [t for t in orden_topo if t not in cola_final]
    finales = [t for t in cola_final if t in descriptores]

    return [descriptores[t] for t in (principales + finales)]


def _construir_y_guardar_backup_empresa_zip(nit, nombre_comercial, volcado_tablas, resumen_conteos):
    """
    Genera y persiste en disco un archivo `.zip` íntegro con:
      1. `backup_{nit}.sql`: Sentencias INSERT restaurables tabla por tabla.
      2. `backup_{nit}.json`: Datos completos estructurados en JSON.
      3. `manifiesto.json`: Metadatos de auditoría y conteo exacto por tabla.
    Retorna `(nombre_archivo_zip, ruta_absoluta_zip)`.
    """
    nit_safe = re.sub(r'[^A-Za-z0-9_-]', '', str(nit or '0')) or '0'
    ts = datetime.now().strftime('%Y%m%d_%H%M%S')
    nombre_zip = f"backup_empresa_{nit_safe}_{ts}.zip"
    ruta_zip = os.path.join(_directorio_backups_empresas(), nombre_zip)

    total_filas = sum(int(v or 0) for v in resumen_conteos.values())
    manifiesto = {
        'sistema': 'BQA-ONE',
        'evento': 'BACKUP_PRE_ELIMINACION_EMPRESA',
        'fecha_generacion': datetime.now().isoformat(),
        'empresa_nit': str(nit),
        'empresa_nombre': str(nombre_comercial),
        'ejecutado_por_usuario': str(session.get('nombre') or 'Sistema'),
        'ejecutado_por_cedula': str(session.get('cedula') or 'N/A'),
        'total_tablas_respaldadas': len(resumen_conteos),
        'total_registros_respaldados': total_filas,
        'registros_por_tabla': resumen_conteos
    }

    lineas_sql = [
        "-- =============================================================================",
        "-- BACKUP AUTOMÁTICO PRE-ELIMINACIÓN DE EMPRESA | BQA-ONE",
        f"-- NIT: {nit} | Razón Social: {nombre_comercial}",
        f"-- Fecha Generación: {manifiesto['fecha_generacion']}",
        f"-- Ejecutado por: {manifiesto['ejecutado_por_usuario']} (CC: {manifiesto['ejecutado_por_cedula']})",
        "-- =============================================================================",
        "SET FOREIGN_KEY_CHECKS = 0;",
        "START TRANSACTION;",
        ""
    ]

    datos_json_limpios = {}
    tablas_orden_restauracion = list(reversed(list(volcado_tablas.keys())))

    for tabla in tablas_orden_restauracion:
        filas = volcado_tablas.get(tabla) or []
        datos_json_limpios[tabla] = [
            {str(k): _serializar_valor_json_backup(v) for k, v in fila.items()}
            for fila in filas
        ]
        if not filas:
            continue

        lineas_sql.append(f"-- Tabla `{tabla}` ({len(filas)} registro(s))")
        columnas = list(filas[0].keys())
        cols_sql = ", ".join(f"`{col}`" for col in columnas)
        for fila in filas:
            vals_sql = ", ".join(_escapar_valor_sql(fila.get(col)) for col in columnas)
            lineas_sql.append(f"INSERT INTO `{tabla}` ({cols_sql}) VALUES ({vals_sql});")
        lineas_sql.append("")

    lineas_sql.append("COMMIT;")
    lineas_sql.append("SET FOREIGN_KEY_CHECKS = 1;")

    contenido_sql = "\n".join(lineas_sql)
    contenido_json = json.dumps(
        datos_json_limpios,
        ensure_ascii=False,
        indent=2,
        default=_serializar_valor_json_backup
    )
    contenido_manifiesto = json.dumps(
        manifiesto,
        ensure_ascii=False,
        indent=2,
        default=_serializar_valor_json_backup
    )

    with zipfile.ZipFile(ruta_zip, mode='w', compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(f"backup_{nit_safe}.sql", contenido_sql.encode('utf-8'))
        zf.writestr(f"backup_{nit_safe}.json", contenido_json.encode('utf-8'))
        zf.writestr("manifiesto.json", contenido_manifiesto.encode('utf-8'))

    if not os.path.isfile(ruta_zip) or os.path.getsize(ruta_zip) == 0:
        raise IOError("No se pudo verificar la integridad del archivo de backup ZIP en disco.")

    return nombre_zip, ruta_zip


# ==============================================================================
# MOTOR DINÁMICO DE MATRIZ_MAESTRA (CERO PAQUETES NI ARCHIVOS QUEMADOS - LEY 2)
# ==============================================================================
def _obtener_matriz_activa(refrescar=False):
    """
    Obtiene el catálogo dinámico de paquetes SaaS y Servicios de Gestión Energética
    desde current_app.config['MATRIZ_MAESTRA'] (sincronizado con disco por app/__init__.py)
    sin variables globales ni diccionarios quemados (Ley 2).
    """
    return obtener_matriz_maestra_activa(refrescar=refrescar)


def _resolver_paquete_desde_item(valor, matriz=None):
    """
    Resuelve dinámicamente una clave, alias o submódulo hacia su paquete canónico en
    MATRIZ_MAESTRA (incluyendo 'URE-GLP' y paquetes 'SAAS'). Retorna '' si corresponde
    a módulos independientes fuera de paquetes (ej. carga/báscula).
    """
    texto = str(valor or '').strip()
    if not texto:
        return ''

    pkg_directo = normalizar_clave_paquete(texto)
    if pkg_directo:
        return pkg_directo

    catalogo = matriz if isinstance(matriz, dict) else _obtener_matriz_activa()
    val_low = texto.lower()
    val_up = texto.upper()

    if val_up in catalogo:
        return val_up

    for pkg_key, pkg_cfg in catalogo.items():
        clave_canon = str(pkg_key).strip().upper()
        aliases = [str(a).strip().lower() for a in pkg_cfg.get('aliases_paquete', []) if str(a or '').strip()]
        submods = [str(s).strip().lower() for s in pkg_cfg.get('submodulos_incluidos', []) if str(s or '').strip()]
        if val_low in aliases or val_low in submods:
            return clave_canon

    return ''


def _construir_conjunto_claves_paquetes(matriz):
    """
    Construye dinámicamente el conjunto completo de claves, aliases y submódulos
    pertenecientes a todos los paquetes registrados actualmente en MATRIZ_MAESTRA.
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

        col_ure = str(pkg_cfg.get('columna_ure') or '').strip()
        if col_ure:
            claves.add(col_ure)
            claves.add(col_ure.lower())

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


def _inferir_metadatos_perfil(perfil_nombre, operacion=''):
    """
    Determina de forma 100% dinámica (tipo_modulo, rol_base, paquete) para un perfil
    consultando MATRIZ_MAESTRA, sin listas rígidas de paquetes.
    """
    p_low = str(perfil_nombre or '').strip().lower()
    op_str = str(operacion or '').strip()

    if (
        p_low in ('administrador_operaciones', 'admin_general', 'gerente_bqa')
        or ('webmaster' in p_low and 'controlador' not in p_low and 'operador' not in p_low)
    ):
        return 'administrativo', 'administrador', None

    matriz = _obtener_matriz_activa()
    descriptor = resolver_descriptor_perfil_matriz(p_low)
    if descriptor:
        return (
            descriptor.get('tipo_modulo', 'operativo'),
            descriptor.get('rol_base', 'operador'),
            descriptor.get('paquete')
        )

    paquete_inf = _resolver_paquete_desde_item(op_str, matriz) or None
    if not paquete_inf:
        for pkg_key, pkg_cfg in matriz.items():
            tokens_pkg = (
                [pkg_key.lower(), pkg_key.lower().replace('-', '_')]
                + [str(a).strip().lower() for a in pkg_cfg.get('aliases_paquete', []) if str(a or '').strip()]
                + [str(s).strip().lower() for s in pkg_cfg.get('submodulos_incluidos', []) if str(s or '').strip()]
            )
            if any(tok and len(tok) >= 3 and tok in p_low for tok in tokens_pkg):
                paquete_inf = pkg_key
                break

    if any(k in p_low for k in ('controlador', 'gestor', 'supervisor', 'controlfacturas')):
        rol_base_inf = 'controlador'
    elif 'admin' in p_low or 'gerente' in p_low or 'webmaster' in p_low:
        rol_base_inf = 'administrador'
    else:
        rol_base_inf = 'operador'

    tipo_mod_inf = 'administrativo' if rol_base_inf == 'administrador' else 'operativo'
    return tipo_mod_inf, rol_base_inf, paquete_inf


def _orden_jerarquico_rol_base(rol_base, perfil_nombre=''):
    """
    Retorna el peso numérico de jerarquía funcional para ordenar perfiles y usuarios
    de forma limpia: Administrador Raíz -> Administrador Operaciones -> Controlador -> Operador.
    """
    p_low = str(perfil_nombre or '').strip().lower()
    r_low = str(rol_base or '').strip().lower()

    if p_low in ('gerente_bqa', 'webmaster', 'webmaster_admin', 'webmaster_baqone', 'admin_general'):
        return 0
    if p_low == 'administrador_operaciones':
        return 1
    if r_low == 'administrador' or ('webmaster' in p_low and 'controlador' not in p_low and 'operador' not in p_low):
        return 2
    if r_low == 'controlador' or any(k in p_low for k in ('controlador', 'gestor', 'supervisor')):
        return 3
    if 'verificador' in p_low:
        return 4
    if r_low == 'operador' or 'operador' in p_low:
        return 5
    return 6


def _clasificar_grupo_perfil(paquete, operacion, rol_base, perfil_nombre, orden_paquetes):
    """
    Clasifica cada perfil en un bloque visual ordenado:
      0 -> Administración y Gobernanza Transversal
      1..N -> Paquetes SaaS / Servicios Energéticos según orden en MATRIZ_MAESTRA
      N+1 -> Servicios Independientes
    """
    pkg_str = str(paquete or '').strip().upper()
    op_str = str(operacion or '').strip()
    r_low = str(rol_base or '').strip().lower()
    p_low = str(perfil_nombre or '').strip().lower()

    if pkg_str:
        idx_pkg = orden_paquetes.index(pkg_str) + 1 if pkg_str in orden_paquetes else (len(orden_paquetes) + 1)
        return idx_pkg, f"PAQUETE {pkg_str}"

    if (
        r_low == 'administrador'
        or p_low in ('admin_general', 'administrador_operaciones', 'gerente_bqa')
        or op_str.lower() in ('admin', 'operaciones', 'administracion')
        or ('webmaster' in p_low and 'controlador' not in p_low and 'operador' not in p_low)
    ):
        return 0, "ADMINISTRACIÓN TRANSVERSAL"

    etiqueta_srv = op_str.upper() if op_str else "INDEPENDIENTE"
    return len(orden_paquetes) + 2, f"SERVICIO {etiqueta_srv}"


def _obtener_paquetes_y_controladores_empresa(cur, nit_empresa, matriz_override=None):
    """
    Consulta en BD los paquetes activos contratados por `nit_empresa` (incluyendo
    `URE_GLP` y paquetes `SAAS`) cruzando dinámicamente contra MATRIZ_MAESTRA y
    construye las tarjetas CONTROLADOR habilitadas para esa empresa.
    """
    nit_str = str(nit_empresa or '').strip()
    if not nit_str:
        return [], []

    matriz = matriz_override if isinstance(matriz_override, dict) else _obtener_matriz_activa()
    tiene_ure = _empresas_tiene_columna_ure_glp(cur)

    if tiene_ure:
        cur.execute(
            "SELECT submodulos_activos, tipo_empresa, URE_GLP FROM empresas WHERE nit = %s LIMIT 1",
            (nit_str,)
        )
    else:
        cur.execute(
            "SELECT submodulos_activos, tipo_empresa FROM empresas WHERE nit = %s LIMIT 1",
            (nit_str,)
        )
    row_emp = cur.fetchone()
    sub_list = []
    tipo_emp = ''
    ure_glp_activo = False
    if row_emp:
        if isinstance(row_emp, dict):
            raw_sub = row_emp.get('submodulos_activos')
            tipo_emp = str(row_emp.get('tipo_empresa') or '').strip().lower()
            ure_glp_activo = row_emp.get('URE_GLP') in (1, True, '1') if tiene_ure else False
        else:
            raw_sub = row_emp[0]
            tipo_emp = str(row_emp[1] or '').strip().lower()
            ure_glp_activo = (row_emp[2] in (1, True, '1')) if (tiene_ure and len(row_emp) > 2) else False
        sub_list = parsear_json_lista(raw_sub)

    cur.execute(
        "SELECT modulo FROM modulos_empresas_autorizadas WHERE id_empresa = %s AND estatus = 'activo'",
        (nit_str,)
    )
    rows_mod = cur.fetchall() or []
    mods_bd = [
        str(r['modulo'] if isinstance(r, dict) else r[0]).strip()
        for r in rows_mod
        if (r['modulo'] if isinstance(r, dict) else r[0])
    ]

    es_super_tenant = (nit_str == '901811727' or 'webmaster' in tipo_emp)

    paquetes_detectados = []
    if es_super_tenant:
        paquetes_detectados = list(matriz.keys())
    else:
        if ure_glp_activo and 'URE-GLP' in matriz:
            paquetes_detectados.append('URE-GLP')
        for item in (mods_bd + sub_list):
            pkg_res = _resolver_paquete_desde_item(item, matriz)
            if pkg_res and pkg_res in matriz and pkg_res not in paquetes_detectados:
                paquetes_detectados.append(pkg_res)

    paquetes_activos = [k for k in matriz.keys() if k in paquetes_detectados] + [
        p for p in paquetes_detectados if p not in matriz
    ]

    controladores_disponibles = []
    claves_vistas = set()
    for pkg_key in paquetes_activos:
        pkg_data = matriz.get(pkg_key) or {}
        cat_pkg = str(pkg_data.get('categoria') or 'SAAS').strip().upper()
        for ctrl in pkg_data.get('controladores_hub', []):
            c_canon = normalizar_clave_controlador(ctrl.get('clave'))
            if c_canon and c_canon not in claves_vistas:
                claves_vistas.add(c_canon)
                controladores_disponibles.append({
                    'clave': c_canon,
                    'nombre': ctrl.get('nombre', c_canon),
                    'icono': ctrl.get('icono') or pkg_data.get('icono') or '🧩',
                    'paquete': pkg_key,
                    'categoria': cat_pkg,
                    'badge_class': ctrl.get('badge_class') or pkg_data.get('badge_class', 'bg-info text-dark'),
                    'chip_class': ctrl.get('chip_class') or pkg_data.get('chip_class', 'pkg-generic'),
                    'ruta': ctrl.get('ruta', ''),
                    'archivo': ctrl.get('archivo', ''),
                    'archivo_backend': ctrl.get('archivo_backend', ''),
                    'descripcion': ctrl.get('descripcion', '')
                })

    return paquetes_activos, controladores_disponibles


def _extraer_datos_y_lista_modulos_request():
    """
    Unifica la lectura de peticiones administrativas enviadas vía FormData o JSON
    sin perder listas multivalor (como `modulos[]` o `modulos`).
    """
    if request.is_json:
        body = request.get_json(silent=True) or {}
        modulos_raw = parsear_json_lista(body.get('modulos', body.get('modulos[]', [])))
        return body, modulos_raw

    form_dict = request.form.to_dict(flat=True)
    modulos_raw = request.form.getlist('modulos[]')
    if not modulos_raw:
        modulos_raw = request.form.getlist('modulos')
    if not modulos_raw and form_dict.get('modulos_json'):
        modulos_raw = parsear_json_lista(form_dict.get('modulos_json'))
    return form_dict, modulos_raw


def _interpretar_bandera_booleana(valor, defecto=False):
    if valor is None or str(valor).strip() == '':
        return defecto
    if isinstance(valor, bool):
        return valor
    if isinstance(valor, (int, float)):
        return bool(valor)
    return str(valor).strip().lower() in ('1', 'true', 'si', 'sí', 'yes', 'on', 'activo')


# ==============================================================================
# AUDITORÍA TRANSACCIONAL ATÓMICA BQA-ONE (ESQUEMA ESTRICTO LEY 8)
# ==============================================================================
def registrar_operacion_bqa(cur, accion, datos, empresa_override=None, empresa_id_override=None):
    """
    Registra atómicamente toda mutación administrativa en `registro_operaciones_bqa_one`
    dentro de la misma transacción activa del cursor `cur` (Ley 8).
    """
    if hasattr(datos, 'to_dict'):
        limpio = datos.to_dict(flat=False)
        limpio = {k: (v[0] if isinstance(v, list) and len(v) == 1 else v) for k, v in limpio.items()}
    elif isinstance(datos, dict):
        limpio = dict(datos)
    else:
        limpio = {'raw': str(datos)}

    limpio.pop('csrf_token', None)
    for clave_sensible in ('password', 'usuario_password'):
        if clave_sensible in limpio and limpio[clave_sensible]:
            limpio[clave_sensible] = '***PROTEGIDO***'

    limpio_serializable = _serializar_valor_json_backup(limpio)

    registrar_operacion_ley8(
        cur=cur,
        accion=accion,
        datos=limpio_serializable,
        backend_emisor='bp_901811727_admin.py',
        backend='bp_901811727_admin',
        empresa_override=empresa_override,
        empresa_id_override=empresa_id_override
    )


# ==============================================================================
# APIs DE MATRIZ MAESTRA DINÁMICA, BACKUPS Y OPCIONES DE PERFILES / CONTROLADORES
# ==============================================================================
@bp_admin.route('/api/admin/descargar_backup_empresa/<path:nombre_archivo>', methods=['GET'])
@login_required_custom
@admin_corporativo_required
def descargar_backup_empresa(nombre_archivo):
    """
    Descarga segura del archivo ZIP de respaldo automático generado antes de
    eliminar una empresa. Valida estrictamente el patrón del nombre contra Path Traversal.
    """
    nombre_limpio = os.path.basename(str(nombre_archivo or '').strip())
    if not re.match(r'^backup_empresa_[A-Za-z0-9_-]+_\d{8}_\d{6}\.zip$', nombre_limpio):
        return jsonify(success=False, message="Nombre de archivo de backup inválido."), 400

    dir_backups = _directorio_backups_empresas()
    ruta_full = os.path.join(dir_backups, nombre_limpio)
    if not os.path.isfile(ruta_full):
        return jsonify(success=False, message="El archivo de backup solicitado no existe."), 404

    return send_from_directory(
        dir_backups,
        nombre_limpio,
        as_attachment=True,
        mimetype='application/zip'
    )


@bp_admin.route('/api/matriz_maestra', methods=['GET'])
@login_required_custom
@admin_entidad_required
def api_matriz_maestra():
    """
    Retorna el catálogo actualizado y autodescubierto de MATRIZ_MAESTRA,
    incluyendo división por categoría ('SAAS' vs 'SERVICIO_ENERGETICO'),
    paquete URE-GLP y cualquier nuevo archivo backend (.py) / frontend (.html).
    """
    matriz = _obtener_matriz_activa(refrescar=True)
    resp = jsonify(
        success=True,
        paquetes_orden=list(matriz.keys()),
        matriz=matriz
    )
    resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
    return resp


@bp_admin.route('/api/admin/opciones_usuario_empresa', methods=['GET'])
@login_required_custom
@admin_entidad_required
def api_opciones_usuario_empresa():
    """
    Retorna dinámicamente para una empresa específica (`empresa_id`):
    1. Sus paquetes activos (SAAS y/o SERVICIO_ENERGETICO como URE-GLP) según MATRIZ_MAESTRA.
    2. La lista de perfiles habilitados para asignar a usuarios (incluyendo `administrador_operaciones`).
    3. Las tarjetas `CONTROLADOR` habilitadas en esa empresa para los switches de `administrador_operaciones`.
    """
    req_emp = request.args.get('empresa_id', '').strip()
    empresa_id, es_corp = _resolver_empresa_objetivo_admin(req_emp)

    if not es_corp and req_emp and req_emp != empresa_id:
        return jsonify(success=False, message="Acceso denegado a opciones de otro inquilino."), 403

    if not empresa_id:
        return jsonify(
            success=True,
            empresa_id='',
            paquetes_activos=[],
            perfiles=[],
            controladores_disponibles=[]
        )

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        matriz = _obtener_matriz_activa(refrescar=True)

        paquetes_activos, controladores_disponibles = _obtener_paquetes_y_controladores_empresa(
            cur,
            empresa_id,
            matriz_override=matriz
        )

        cur.execute("""
            SELECT id, perfil, operacion, archivo_destino, tipo_modulo, rol_base, paquete
            FROM perfiles
            WHERE nit = %s
            ORDER BY
                CASE WHEN perfil = 'administrador_operaciones' THEN 0 ELSE 1 END ASC,
                paquete ASC,
                rol_base ASC,
                perfil ASC
        """, (empresa_id,))
        perfiles_bd = cur.fetchall() or []

        nombres_en_lista = set()
        perfiles_salida = []

        if paquetes_activos:
            for pf_row in perfiles_bd:
                if str(pf_row.get('perfil', '')).strip().lower() == 'administrador_operaciones':
                    nombres_en_lista.add('administrador_operaciones')
                    perfiles_salida.append({
                        'id': pf_row.get('id'),
                        'perfil': 'administrador_operaciones',
                        'operacion': pf_row.get('operacion') or 'operaciones',
                        'archivo_destino': 'B_hub_operaciones.html',
                        'tipo_modulo': 'administrativo',
                        'rol_base': 'administrador',
                        'paquete': None
                    })
                    break

            if 'administrador_operaciones' not in nombres_en_lista:
                nombres_en_lista.add('administrador_operaciones')
                perfiles_salida.append({
                    'id': None,
                    'perfil': 'administrador_operaciones',
                    'operacion': 'operaciones',
                    'archivo_destino': 'B_hub_operaciones.html',
                    'tipo_modulo': 'administrativo',
                    'rol_base': 'administrador',
                    'paquete': None
                })

        for pkg_key in paquetes_activos:
            for pf_mat in matriz.get(pkg_key, {}).get('perfiles', []):
                p_nom = str(pf_mat.get('perfil', '')).strip()
                p_low = p_nom.lower()
                if p_low and p_low not in nombres_en_lista:
                    id_match = None
                    for pf_bd in perfiles_bd:
                        if normalizar_nombre_perfil(pf_bd.get('perfil')) == p_low:
                            id_match = pf_bd.get('id')
                            break
                    nombres_en_lista.add(p_low)
                    perfiles_salida.append({
                        'id': id_match,
                        'perfil': p_nom,
                        'operacion': pf_mat.get('operacion', pkg_key),
                        'archivo_destino': pf_mat.get('archivo', ''),
                        'tipo_modulo': pf_mat.get('tipo_modulo', 'operativo'),
                        'rol_base': pf_mat.get('rol_base', 'operador'),
                        'paquete': pf_mat.get('paquete', pkg_key)
                    })

        for pf_bd in perfiles_bd:
            p_nom = normalizar_nombre_perfil(pf_bd.get('perfil'))
            if p_nom and p_nom not in nombres_en_lista:
                nombres_en_lista.add(p_nom)
                perfiles_salida.append({
                    'id': pf_bd.get('id'),
                    'perfil': p_nom,
                    'operacion': pf_bd.get('operacion') or '',
                    'archivo_destino': pf_bd.get('archivo_destino') or '',
                    'tipo_modulo': pf_bd.get('tipo_modulo') or 'operativo',
                    'rol_base': pf_bd.get('rol_base') or 'operador',
                    'paquete': pf_bd.get('paquete')
                })

        resp = jsonify(
            success=True,
            empresa_id=empresa_id,
            paquetes_activos=paquetes_activos,
            perfiles=perfiles_salida,
            controladores_disponibles=controladores_disponibles
        )
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception as e:
        return jsonify(success=False, message=str(e)), 500
    finally:
        if cur:
            cur.close()


# ==============================================================================
# CRUD COMPLETO CORPORATIVO DE EMPRESAS Y PAQUETES (SAAS / ENERGÉTICO / AMBOS)
# ==============================================================================
@bp_admin.route('/obtener_todas_empresas', methods=['GET'])
@login_required_custom
@admin_corporativo_required
def obtener_todas_empresas():
    """
    Lista en tiempo real todas las empresas registradas junto con sus paquetes
    activos (SAAS y/o SERVICIO_ENERGETICO como URE-GLP), banderas `es_cliente_saas`,
    `es_cliente_energetico` y `ure_glp`, conteo de usuarios y perfiles,
    refrescando snapshot InnoDB (Ley 5) y compatible con ONLY_FULL_GROUP_BY.
    """
    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        matriz = _obtener_matriz_activa(refrescar=True)
        claves_paquetes = _construir_conjunto_claves_paquetes(matriz)
        tiene_ure = _empresas_tiene_columna_ure_glp(cur)

        col_ure_select = "e.URE_GLP," if tiene_ure else "0 AS URE_GLP,"
        col_ure_group = ", e.URE_GLP" if tiene_ure else ""
        cur.execute(f"""
            SELECT e.id,
                   e.nit,
                   e.nombre_comercial,
                   e.tipo_empresa,
                   {col_ure_select}
                   e.submodulos_activos,
                   GROUP_CONCAT(m.modulo) AS modulos
            FROM empresas e
            LEFT JOIN modulos_empresas_autorizadas m
              ON e.nit = m.id_empresa AND m.estatus = 'activo'
            WHERE e.nit IS NOT NULL
            GROUP BY e.id, e.nit, e.nombre_comercial, e.tipo_empresa, e.submodulos_activos{col_ure_group}
            ORDER BY e.nombre_comercial ASC
        """)
        filas_emp = cur.fetchall() or []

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

        empresas_salida = []
        for row in filas_emp:
            nit_str = str(row.get('nit') or '').strip()
            tipo_bd = str(row.get('tipo_empresa') or 'general').strip()
            es_super = (nit_str == '901811727' or 'webmaster' in tipo_bd.lower())
            tipo_val = 'webmaster' if es_super else 'general'
            ure_glp_flag = 1 if (row.get('URE_GLP') in (1, True, '1')) else 0

            modulos_str = row.get('modulos')
            mods_raw = [m.strip() for m in str(modulos_str).split(',') if m.strip()] if modulos_str else []
            sub_lista = parsear_json_lista(row.get('submodulos_activos'))

            paquetes_detectados = []
            servicios_indep = []

            if es_super:
                paquetes_detectados = list(matriz.keys())
            elif ure_glp_flag == 1 and 'URE-GLP' in matriz:
                paquetes_detectados.append('URE-GLP')

            for item in (mods_raw + sub_lista):
                limpio = str(item or '').strip()
                if not limpio:
                    continue
                pkg_res = _resolver_paquete_desde_item(limpio, matriz)
                if pkg_res and pkg_res in matriz:
                    if pkg_res not in paquetes_detectados:
                        paquetes_detectados.append(pkg_res)
                elif limpio not in claves_paquetes and limpio.lower() not in claves_paquetes:
                    if limpio not in servicios_indep:
                        servicios_indep.append(limpio)

            paquetes_ordenados = [k for k in matriz.keys() if k in paquetes_detectados] + [
                p for p in paquetes_detectados if p not in matriz
            ]
            clasificados = clasificar_paquetes_por_categoria(paquetes_ordenados, matriz=matriz)
            paquetes_saas = clasificados['saas']
            paquetes_energeticos = clasificados['energeticos']

            es_cliente_saas = bool(len(paquetes_saas) > 0)
            es_cliente_energetico = bool(len(paquetes_energeticos) > 0 or ure_glp_flag == 1)

            sub_unificados = list(dict.fromkeys(paquetes_ordenados + sub_lista + mods_raw))

            empresas_salida.append({
                'id': row.get('id'),
                'nit': nit_str,
                'nombre_comercial': row.get('nombre_comercial') or '',
                'tipo_empresa': tipo_val,
                'ure_glp': 1 if es_cliente_energetico else 0,
                'es_cliente_saas': es_cliente_saas,
                'es_cliente_energetico': es_cliente_energetico,
                'paquetes_activos': paquetes_ordenados,
                'paquetes_saas': paquetes_saas,
                'paquetes_energeticos': paquetes_energeticos,
                'modulos_activos': list(dict.fromkeys(paquetes_ordenados + servicios_indep)),
                'submodulos_activos': sub_unificados,
                'servicios_independientes': servicios_indep,
                'total_usuarios': mapa_usuarios.get(nit_str, 0),
                'total_perfiles': mapa_perfiles.get(nit_str, 0),
                'es_protegida': es_super
            })

        resp = jsonify(
            success=True,
            empresas=empresas_salida,
            matriz=matriz
        )
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception as e:
        return jsonify(success=False, message=f"Error listando empresas: {str(e)}"), 500
    finally:
        if cur:
            cur.close()
			
@bp_admin.route('/gestionar_empresa', methods=['POST'])
@login_required_custom
@admin_corporativo_required
def gestionar_empresa():
    """
    CRUD Transaccional Completo de Empresas (crear / editar / eliminar):
    - Crear y Editar: Soporta clientes de Software SaaS (`SAAS`), clientes de Gestión
      Energética (`SERVICIO_ENERGETICO` -> `URE-GLP`) o ambos servicios simultáneamente,
      sincronizando atómicamente `empresas.URE_GLP`, `modulos_empresas_autorizadas`
      (usando `modulos_bd_incluidos` de `MATRIZ_MAESTRA`), `submodulos_activos` y los
      perfiles del paquete + `admin_general` + `administrador_operaciones`.
    - Eliminar: Protege al Super-Tenant `901811727` y a la empresa en sesión activa,
      descubre dinámicamente TODAS las tablas Multi-Tenant vía INFORMATION_SCHEMA,
      genera backup ZIP automático previo (SQL + JSON + manifiesto), purga con
      `FOR UPDATE` + Retry/Backoff (Ley 5) y audita en `registro_operaciones_bqa_one` (Ley 8).
    """
    d, modulos_seleccionados = _extraer_datos_y_lista_modulos_request()
    accion = str(d.get('accion') or 'crear').strip().lower()
    nit = str(d.get('nit') or '').strip()
    nombre_comercial = str(d.get('nombre_comercial') or '').strip()

    if not nit:
        return jsonify(success=False, message="El NIT de la empresa es obligatorio."), 400

    # ==========================================================================
    # RAMA 1: ELIMINACIÓN INTEGRAL CON BACKUP AUTOMÁTICO PREVIO (.ZIP SQL+JSON)
    # ==========================================================================
    if accion == 'eliminar':
        nit_sesion = str(session.get('empresa_id') or session.get('nit') or '').strip()
        if nit == '901811727':
            return jsonify(
                success=False,
                message="Operación bloqueada: No está permitido eliminar la empresa corporativa raíz Baquía-EMS SAS (901811727)."
            ), 403

        if nit == nit_sesion:
            return jsonify(
                success=False,
                message="Operación bloqueada: No puede eliminar la empresa con la que mantiene su sesión activa."
            ), 400

        for intento in range(3):
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            ruta_zip_creada = None
            try:
                cur.execute(
                    "SELECT id, nit, nombre_comercial, tipo_empresa, submodulos_activos "
                    "FROM empresas WHERE nit = %s FOR UPDATE",
                    (nit,)
                )
                emp_eliminar = cur.fetchone()
                if not emp_eliminar:
                    mysql.connection.rollback()
                    return jsonify(success=False, message=f"La empresa con NIT {nit} no existe."), 404

                tipo_previo = str(emp_eliminar.get('tipo_empresa') or '').strip()
                nombre_previo = str(emp_eliminar.get('nombre_comercial') or nit).strip()

                if 'webmaster' in tipo_previo.lower():
                    mysql.connection.rollback()
                    return jsonify(
                        success=False,
                        message="Operación bloqueada: No se puede eliminar una entidad corporativa clasificada como webmaster."
                    ), 403

                descriptores_tablas = _descubrir_tablas_inquilino_ordenadas(cur, nit)

                volcado_tablas = {}
                resumen_respaldo = {}
                for desc in descriptores_tablas:
                    nombre_tabla = desc['tabla']
                    if desc['modo'] == 'directo':
                        col_tenant = desc['columna_tenant']
                        cur.execute(
                            f"SELECT * FROM `{nombre_tabla}` WHERE `{col_tenant}` = %s FOR UPDATE",
                            (nit,)
                        )
                    else:
                        col_hija = desc['columna_hija']
                        tbl_padre = desc['tabla_padre']
                        col_padre = desc['columna_padre']
                        col_tenant_padre = desc['columna_tenant_padre']
                        cur.execute(
                            f"SELECT ch.* FROM `{nombre_tabla}` ch "
                            f"INNER JOIN `{tbl_padre}` pa ON ch.`{col_hija}` = pa.`{col_padre}` "
                            f"WHERE pa.`{col_tenant_padre}` = %s FOR UPDATE",
                            (nit,)
                        )

                    filas_tbl = cur.fetchall() or []
                    if filas_tbl:
                        volcado_tablas[nombre_tabla] = filas_tbl
                        resumen_respaldo[nombre_tabla] = len(filas_tbl)

                nombre_zip, ruta_zip_creada = _construir_y_guardar_backup_empresa_zip(
                    nit=nit,
                    nombre_comercial=nombre_previo,
                    volcado_tablas=volcado_tablas,
                    resumen_conteos=resumen_respaldo
                )

                resumen_eliminados = {}
                cur.execute("SET FOREIGN_KEY_CHECKS = 0")
                try:
                    for desc in descriptores_tablas:
                        nombre_tabla = desc['tabla']
                        if nombre_tabla not in resumen_respaldo:
                            continue
                        if desc['modo'] == 'directo':
                            col_tenant = desc['columna_tenant']
                            cur.execute(
                                f"DELETE FROM `{nombre_tabla}` WHERE `{col_tenant}` = %s",
                                (nit,)
                            )
                        else:
                            col_hija = desc['columna_hija']
                            tbl_padre = desc['tabla_padre']
                            col_padre = desc['columna_padre']
                            col_tenant_padre = desc['columna_tenant_padre']
                            cur.execute(
                                f"DELETE ch FROM `{nombre_tabla}` ch "
                                f"INNER JOIN `{tbl_padre}` pa ON ch.`{col_hija}` = pa.`{col_padre}` "
                                f"WHERE pa.`{col_tenant_padre}` = %s",
                                (nit,)
                            )
                        resumen_eliminados[nombre_tabla] = int(cur.rowcount or 0)
                finally:
                    cur.execute("SET FOREIGN_KEY_CHECKS = 1")

                total_registros_eliminados = sum(resumen_eliminados.values())

                payload_audit = {
                    'accion_empresa': 'eliminar_integral_con_backup',
                    'nit': nit,
                    'nombre_comercial': nombre_previo,
                    'backup_archivo': nombre_zip,
                    'total_tablas_purgadas': len(resumen_eliminados),
                    'total_registros_eliminados': total_registros_eliminados,
                    'dependencias_eliminadas': resumen_eliminados
                }
                registrar_operacion_bqa(
                    cur,
                    'ELIMINAR_EMPRESA_INTEGRAL_CONBACKUP',
                    payload_audit,
                    empresa_override=nombre_previo,
                    empresa_id_override=nit
                )
                mysql.connection.commit()

                registrar_auditoria(
                    empresa_id=nit,
                    empresa_nombre=nombre_previo,
                    modulo='Admin_Empresas',
                    usuario=f"{session.get('cedula')} - {session.get('nombre')}",
                    accion='ELIMINACION_EMPRESA_CON_BACKUP',
                    detalle=json.dumps(payload_audit, ensure_ascii=False, default=_serializar_valor_json_backup),
                    nivel='WARN'
                )

                return jsonify(
                    success=True,
                    message=(
                        f"Backup automático generado ({nombre_zip}) con {total_registros_eliminados} registro(s) "
                        f"en {len(resumen_eliminados)} tabla(s). Empresa '{nombre_previo}' (NIT {nit}), "
                        f"sus perfiles, usuarios y todos sus datos asociados fueron eliminados correctamente."
                    ),
                    nit_eliminado=nit,
                    backup_archivo=nombre_zip,
                    backup_url=f"/api/admin/descargar_backup_empresa/{nombre_zip}",
                    total_tablas_purgadas=len(resumen_eliminados),
                    total_registros_respaldados=total_registros_eliminados,
                    resumen_eliminacion=resumen_eliminados
                )
            except Exception as e:
                mysql.connection.rollback()
                if ruta_zip_creada and os.path.isfile(ruta_zip_creada):
                    try:
                        os.remove(ruta_zip_creada)
                    except Exception:
                        pass
                if _es_error_concurrencia_mysql(e) and intento < 2:
                    time.sleep(0.4 * (intento + 1))
                    continue
                return jsonify(
                    success=False,
                    message=f"Operación abortada sin eliminar datos (Rollback aplicado): {str(e)}"
                ), 500
            finally:
                cur.close()
        return jsonify(success=False, message="Error de concurrencia al eliminar empresa. Intente nuevamente."), 500

    # ==========================================================================
    # RAMA 2: CREACIÓN Y EDICIÓN ATÓMICA DE EMPRESA (SAAS / ENERGÉTICO / AMBOS)
    # ==========================================================================
    if not nombre_comercial:
        return jsonify(success=False, message="NIT y Nombre Comercial son obligatorios."), 400

    matriz_activa = _obtener_matriz_activa(refrescar=True)
    claves_paquetes_y_derivados = _construir_conjunto_claves_paquetes(matriz_activa)

    paquetes_validos = []
    for m in modulos_seleccionados:
        pkg_res = _resolver_paquete_desde_item(m, matriz_activa)
        if pkg_res and pkg_res in matriz_activa and pkg_res not in paquetes_validos:
            paquetes_validos.append(pkg_res)

    flag_saas_req = d.get('es_cliente_saas')
    flag_ener_req = d.get('es_cliente_energetico')
    tiene_flag_saas = (flag_saas_req is not None and str(flag_saas_req).strip() != '')
    tiene_flag_ener = (flag_ener_req is not None and str(flag_ener_req).strip() != '')

    if tiene_flag_ener and not _interpretar_bandera_booleana(flag_ener_req):
        paquetes_validos = [
            p for p in paquetes_validos
            if obtener_categoria_paquete(p, matriz=matriz_activa) != 'SERVICIO_ENERGETICO'
        ]
    if tiene_flag_saas and not _interpretar_bandera_booleana(flag_saas_req):
        paquetes_validos = [
            p for p in paquetes_validos
            if obtener_categoria_paquete(p, matriz=matriz_activa) != 'SAAS'
        ]

    tipo_empresa = 'webmaster' if nit == '901811727' else 'general'
    mapa_ure = obtener_columnas_ure_paquetes(paquetes_validos, matriz=matriz_activa)
    ure_glp_final = int(mapa_ure.get('URE_GLP', 0))

    for intento in range(3):
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        try:
            tiene_ure_col = _empresas_tiene_columna_ure_glp(cur)
            servicios_independientes_previos = []
            mods_independientes_bd_previos = []

            if accion == 'crear':
                cur.execute("SELECT id FROM empresas WHERE nit = %s FOR UPDATE", (nit,))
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
            else:
                cur.execute(
                    "SELECT id, nombre_comercial, tipo_empresa, submodulos_activos "
                    "FROM empresas WHERE nit = %s FOR UPDATE",
                    (nit,)
                )
                emp_previa = cur.fetchone()
                if not emp_previa:
                    mysql.connection.rollback()
                    return jsonify(success=False, message="La empresa indicada no existe."), 404

                cur.execute(
                    "SELECT nit FROM empresas WHERE nombre_comercial = %s AND nit <> %s FOR UPDATE",
                    (nombre_comercial, nit)
                )
                if cur.fetchone():
                    mysql.connection.rollback()
                    return jsonify(
                        success=False,
                        message=f"El Nombre Comercial '{nombre_comercial}' ya está asignado a otra empresa."
                    ), 400

                for s_prev in parsear_json_lista(emp_previa.get('submodulos_activos')):
                    s_trim = str(s_prev or '').strip()
                    if (
                        s_trim
                        and not _resolver_paquete_desde_item(s_trim, matriz_activa)
                        and s_trim not in claves_paquetes_y_derivados
                        and s_trim.lower() not in claves_paquetes_y_derivados
                        and s_trim not in servicios_independientes_previos
                    ):
                        servicios_independientes_previos.append(s_trim)

                cur.execute(
                    "SELECT modulo FROM modulos_empresas_autorizadas "
                    "WHERE id_empresa = %s AND estatus = 'activo' FOR UPDATE",
                    (nit,)
                )
                for r_m in (cur.fetchall() or []):
                    m_prev = str(r_m.get('modulo') or '').strip()
                    if (
                        m_prev
                        and not _resolver_paquete_desde_item(m_prev, matriz_activa)
                        and m_prev not in claves_paquetes_y_derivados
                        and m_prev.lower() not in claves_paquetes_y_derivados
                        and m_prev not in mods_independientes_bd_previos
                    ):
                        mods_independientes_bd_previos.append(m_prev)

            # Construcción dinámica de submodulos_activos desde MATRIZ_MAESTRA
            submodulos_finales = []
            for pkg in paquetes_validos:
                if pkg not in submodulos_finales:
                    submodulos_finales.append(pkg)
                for sub_inc in matriz_activa[pkg].get('submodulos_incluidos', []):
                    if sub_inc and sub_inc not in submodulos_finales:
                        submodulos_finales.append(sub_inc)

            for s_ind in servicios_independientes_previos:
                if s_ind not in submodulos_finales:
                    submodulos_finales.append(s_ind)

            submodulos_json = json.dumps(submodulos_finales, ensure_ascii=False)

            if accion == 'crear':
                if tiene_ure_col:
                    cur.execute(
                        "INSERT INTO empresas (nit, nombre_comercial, tipo_empresa, URE_GLP, submodulos_activos) "
                        "VALUES (%s, %s, %s, %s, %s)",
                        (nit, nombre_comercial, tipo_empresa, ure_glp_final, submodulos_json)
                    )
                else:
                    cur.execute(
                        "INSERT INTO empresas (nit, nombre_comercial, tipo_empresa, submodulos_activos) "
                        "VALUES (%s, %s, %s, %s)",
                        (nit, nombre_comercial, tipo_empresa, submodulos_json)
                    )
            else:
                if tiene_ure_col:
                    cur.execute(
                        "UPDATE empresas "
                        "SET nombre_comercial = %s, tipo_empresa = %s, URE_GLP = %s, submodulos_activos = %s "
                        "WHERE nit = %s",
                        (nombre_comercial, tipo_empresa, ure_glp_final, submodulos_json, nit)
                    )
                else:
                    cur.execute(
                        "UPDATE empresas "
                        "SET nombre_comercial = %s, tipo_empresa = %s, submodulos_activos = %s "
                        "WHERE nit = %s",
                        (nombre_comercial, tipo_empresa, submodulos_json, nit)
                    )
                cur.execute("UPDATE perfiles SET empresa = %s WHERE nit = %s", (nombre_comercial, nit))
                cur.execute("UPDATE usuarios SET empresa = %s WHERE empresa_id = %s", (nombre_comercial, nit))
                cur.execute("UPDATE sedes_empresas SET empresa_nombre = %s WHERE empresa_id = %s", (nombre_comercial, nit))
                cur.execute("UPDATE contactos SET empresa = %s WHERE id_empresa = %s", (nombre_comercial, nit))

            # Reconstrucción dinámica de modulos_empresas_autorizadas usando modulos_bd_incluidos
            cur.execute("DELETE FROM modulos_empresas_autorizadas WHERE id_empresa = %s", (nit,))

            modulos_bd_insertar = []
            for pkg in paquetes_validos:
                if pkg not in modulos_bd_insertar:
                    modulos_bd_insertar.append(pkg)
                mods_pkg_cfg = matriz_activa[pkg].get('modulos_bd_incluidos') or []
                if mods_pkg_cfg:
                    for mod_bd in mods_pkg_cfg:
                        mod_str = str(mod_bd or '').strip()
                        if mod_str and mod_str not in modulos_bd_insertar:
                            modulos_bd_insertar.append(mod_str)
                else:
                    for sub_cand in matriz_activa[pkg].get('submodulos_incluidos', []):
                        sub_str = str(sub_cand or '').strip()
                        if sub_str and sub_str.upper() != pkg.upper():
                            if sub_str not in modulos_bd_insertar:
                                modulos_bd_insertar.append(sub_str)
                            break

            for m_ind in mods_independientes_bd_previos:
                if m_ind not in modulos_bd_insertar:
                    modulos_bd_insertar.append(m_ind)

            for mod_ins in modulos_bd_insertar:
                cur.execute(
                    "INSERT INTO modulos_empresas_autorizadas (id_empresa, modulo, estatus) "
                    "VALUES (%s, %s, 'activo')",
                    (nit, mod_ins)
                )

            # Aprovisionamiento determinista de todos los perfiles de cada paquete activo en MATRIZ_MAESTRA
            for pkg in paquetes_validos:
                for p in matriz_activa[pkg].get('perfiles', []):
                    cur.execute(
                        "SELECT id FROM perfiles WHERE nit = %s AND perfil = %s LIMIT 1 FOR UPDATE",
                        (nit, p['perfil'])
                    )
                    row_pf_exist = cur.fetchone()
                    if not row_pf_exist:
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
                    else:
                        cur.execute("""
                            UPDATE perfiles
                            SET empresa = %s,
                                operacion = %s,
                                archivo_destino = %s,
                                tipo_modulo = %s,
                                rol_base = %s,
                                paquete = %s
                            WHERE id = %s AND nit = %s
                        """, (
                            nombre_comercial,
                            p['operacion'],
                            p['archivo'],
                            p.get('tipo_modulo', 'operativo'),
                            p.get('rol_base', 'operador'),
                            p.get('paquete', pkg),
                            row_pf_exist['id'],
                            nit
                        ))

            # Aprovisionamiento de perfiles administrativos transversales (admin_general + administrador_operaciones)
            cur.execute(
                "SELECT id FROM perfiles WHERE nit = %s AND perfil = 'admin_general' LIMIT 1 FOR UPDATE",
                (nit,)
            )
            if not cur.fetchone():
                archivo_admin_def = 'panel_principal.html'
                if paquetes_validos:
                    ctrls_p0 = matriz_activa.get(paquetes_validos[0], {}).get('controladores_hub', [])
                    if ctrls_p0 and ctrls_p0[0].get('archivo'):
                        archivo_admin_def = ctrls_p0[0]['archivo']
                cur.execute("""
                    INSERT INTO perfiles
                    (empresa, nit, operacion, perfil, archivo_destino, tipo_modulo, rol_base, paquete)
                    VALUES (%s, %s, 'admin', 'admin_general', %s, 'administrativo', 'administrador', NULL)
                """, (nombre_comercial, nit, archivo_admin_def))

            if paquetes_validos or accion == 'crear':
                cur.execute(
                    "SELECT id FROM perfiles WHERE nit = %s AND perfil = 'administrador_operaciones' LIMIT 1 FOR UPDATE",
                    (nit,)
                )
                row_adm_op = cur.fetchone()
                if not row_adm_op:
                    cur.execute("""
                        INSERT INTO perfiles
                        (empresa, nit, operacion, perfil, archivo_destino, tipo_modulo, rol_base, paquete)
                        VALUES (%s, %s, 'operaciones', 'administrador_operaciones', 'B_hub_operaciones.html', 'administrativo', 'administrador', NULL)
                    """, (nombre_comercial, nit))
                else:
                    cur.execute("""
                        UPDATE perfiles
                        SET empresa = %s,
                            archivo_destino = 'B_hub_operaciones.html',
                            tipo_modulo = 'administrativo',
                            rol_base = 'administrador',
                            paquete = NULL
                        WHERE id = %s AND nit = %s
                    """, (nombre_comercial, row_adm_op['id'], nit))

            clasificados_res = clasificar_paquetes_por_categoria(paquetes_validos, matriz=matriz_activa)

            payload_audit = {
                'accion_empresa': accion,
                'nit': nit,
                'nombre_comercial': nombre_comercial,
                'ure_glp': ure_glp_final,
                'paquetes_saas': clasificados_res['saas'],
                'paquetes_energeticos': clasificados_res['energeticos'],
                'paquetes_asignados': paquetes_validos,
                'modulos_bd_autorizados': modulos_bd_insertar,
                'submodulos_activos': submodulos_finales
            }
            registrar_operacion_bqa(
                cur,
                'CREAR_EMPRESA_PAQUETES' if accion == 'crear' else 'EDITAR_EMPRESA_PAQUETES',
                payload_audit,
                empresa_override=nombre_comercial,
                empresa_id_override=nit
            )
            mysql.connection.commit()

            if str(session.get('empresa_id') or '').strip() == nit:
                session['empresa'] = nombre_comercial
                session['tipo_empresa'] = tipo_empresa
                session['ure_glp'] = ure_glp_final
                session['paquetes_activos'] = paquetes_validos
                session['modulos_activos'] = modulos_bd_insertar
                session['submodulos_activos'] = submodulos_finales

            verbo = "creada" if accion == 'crear' else "actualizada"
            return jsonify(
                success=True,
                message=f"Empresa '{nombre_comercial}' {verbo} correctamente con sus Paquetes y Perfiles Operativos.",
                empresa={
                    'nit': nit,
                    'nombre_comercial': nombre_comercial,
                    'ure_glp': ure_glp_final,
                    'es_cliente_saas': bool(clasificados_res['saas']),
                    'es_cliente_energetico': bool(clasificados_res['energeticos'] or ure_glp_final == 1),
                    'paquetes_activos': paquetes_validos,
                    'modulos_activos': modulos_bd_insertar,
                    'submodulos_activos': submodulos_finales
                }
            )
        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia_mysql(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify(success=False, message=str(e)), 500
        finally:
            cur.close()
    return jsonify(success=False, message="Error de concurrencia. Intente nuevamente."), 500


@bp_admin.route('/eliminar_empresa', methods=['POST'])
@login_required_custom
@admin_corporativo_required
def eliminar_empresa():
    """
    Endpoint dedicado para eliminación transaccional integral de empresas con backup previo.
    Delega sobre `gestionar_empresa` garantizando las mismas validaciones de seguridad,
    backup automático ZIP, bloqueo pesimista FOR UPDATE y auditoría Ley 8.
    """
    if request.is_json:
        body = request.get_json(silent=True) or {}
        nit = str(body.get('nit') or '').strip()
    else:
        nit = str(request.form.get('nit') or '').strip()

    if not nit:
        return jsonify(success=False, message="Debe especificar el NIT de la empresa a eliminar."), 400

    request_args_backup = None
    if request.is_json:
        body['accion'] = 'eliminar'
    else:
        from werkzeug.datastructures import ImmutableMultiDict
        datos_mut = request.form.to_dict(flat=False)
        datos_mut['accion'] = ['eliminar']
        datos_mut['nit'] = [nit]
        request_args_backup = request.form
        request.form = ImmutableMultiDict([(k, v_item) for k, vals in datos_mut.items() for v_item in vals])

    try:
        return gestionar_empresa()
    finally:
        if request_args_backup is not None:
            request.form = request_args_backup


@bp_admin.route('/registrar_empresa', methods=['POST'])
@login_required_custom
@admin_corporativo_required
def registrar_empresa():
    """Ruta de compatibilidad corporativa delegada al motor unificado `gestionar_empresa`."""
    return gestionar_empresa()


# ==============================================================================
# RUTAS DE GESTIÓN MULTI-TENANT (USUARIOS + PERMISOS GRANULARES, PERFILES, ETC.)
# ==============================================================================
@bp_admin.route('/gestionar_usuario', methods=['POST'])
@login_required_custom
@admin_entidad_required
def gestionar_usuario():
    """
    CRUD Multi-Tenant de Usuarios alineado estrictamente al esquema real de `usuarios`,
    con resolución dinámica de perfiles en MATRIZ_MAESTRA y soporte granular para
    `usuarios.modulos_habilitados_usuario` cuando el perfil es `administrador_operaciones`.
    """
    d = request.form
    accion = str(d.get('accion') or 'crear').strip().lower()
    cedula = str(d.get('cedula') or '').strip()
    req_emp = str(d.get('empresa_id') or '').strip()

    es_corp = _es_admin_corporativo()
    session_emp = str(session.get('empresa_id') or session.get('nit') or '').strip()

    if not es_corp and req_emp and req_emp != session_emp:
        return jsonify(success=False, message="Acceso denegado: No puede gestionar usuarios de otra empresa."), 403

    empresa_id = req_emp if es_corp else session_emp

    if not cedula:
        return jsonify(success=False, message="La cédula del usuario es obligatoria."), 400

    if accion != 'eliminar' and not empresa_id:
        return jsonify(success=False, message="Falta ID de empresa (Validación Multi-Tenant requerida)."), 400

    modulos_usr_raw = request.form.getlist('modulos_habilitados_usuario[]')
    if not modulos_usr_raw:
        modulos_usr_raw = request.form.getlist('modulos_habilitados_usuario')
    if not modulos_usr_raw and d.get('modulos_habilitados_usuario_json'):
        modulos_usr_raw = parsear_json_lista(d.get('modulos_habilitados_usuario_json'))

    matriz = _obtener_matriz_activa()

    for intento in range(3):
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        try:
            if accion == 'eliminar':
                if empresa_id:
                    cur.execute(
                        "SELECT id, empresa_id, empresa FROM usuarios WHERE cedula = %s AND empresa_id = %s FOR UPDATE",
                        (cedula, empresa_id)
                    )
                    row_del = cur.fetchone()
                    if not row_del:
                        mysql.connection.rollback()
                        return jsonify(success=False, message="Usuario no encontrado en la empresa indicada.")
                    cur.execute("DELETE FROM usuarios WHERE id = %s AND empresa_id = %s", (row_del['id'], empresa_id))
                elif es_corp:
                    cur.execute(
                        "SELECT id, empresa_id, empresa FROM usuarios WHERE cedula = %s LIMIT 2 FOR UPDATE",
                        (cedula,)
                    )
                    rows_del = cur.fetchall()
                    if not rows_del:
                        mysql.connection.rollback()
                        return jsonify(success=False, message="Usuario no encontrado.")
                    if len(rows_del) > 1:
                        mysql.connection.rollback()
                        return jsonify(
                            success=False,
                            message="La cédula existe en múltiples empresas. Especifique la empresa para eliminar con aislamiento seguro."
                        ), 400
                    row_del = rows_del[0]
                    empresa_id = str(row_del['empresa_id'])
                    cur.execute("DELETE FROM usuarios WHERE id = %s AND empresa_id = %s", (row_del['id'], empresa_id))
                else:
                    mysql.connection.rollback()
                    return jsonify(success=False, message="Falta ID de empresa."), 400

                registrar_operacion_bqa(
                    cur,
                    'ELIMINAR_USUARIO',
                    {'cedula': cedula, 'empresa_id': empresa_id},
                    empresa_id_override=empresa_id
                )
                mysql.connection.commit()
                return jsonify(success=True, message="Usuario eliminado correctamente.")

            perfil_raw = str(d.get('perfil') or '').strip()
            id_perfil = None
            perfil_nombre = perfil_raw
            if '|' in perfil_raw:
                parts = perfil_raw.split('|', 1)
                if parts[0].isdigit():
                    id_perfil = int(parts[0])
                    perfil_nombre = parts[1].strip()

            perfil_nombre = normalizar_nombre_perfil(perfil_nombre)
            perfil_low = perfil_nombre.lower()

            if not perfil_nombre:
                mysql.connection.rollback()
                return jsonify(success=False, message="Debe seleccionar un perfil válido para el usuario."), 400

            empresa_nombre = str(d.get('empresa_select') or '').strip()
            if not empresa_nombre:
                cur.execute("SELECT nombre_comercial FROM empresas WHERE nit = %s LIMIT 1", (empresa_id,))
                row_em = cur.fetchone()
                empresa_nombre = row_em['nombre_comercial'] if row_em else str(session.get('empresa') or '')

            if not id_perfil:
                cur.execute(
                    "SELECT id FROM perfiles WHERE nit = %s AND perfil = %s LIMIT 1 FOR UPDATE",
                    (empresa_id, perfil_nombre)
                )
                row_pf = cur.fetchone()
                if row_pf:
                    id_perfil = row_pf['id']
                elif perfil_low == 'administrador_operaciones':
                    cur.execute("""
                        INSERT INTO perfiles
                        (empresa, nit, operacion, perfil, archivo_destino, tipo_modulo, rol_base, paquete)
                        VALUES (%s, %s, 'operaciones', 'administrador_operaciones', 'B_hub_operaciones.html', 'administrativo', 'administrador', NULL)
                    """, (empresa_nombre, empresa_id))
                    id_perfil = cur.lastrowid
                else:
                    desc_mat = resolver_descriptor_perfil_matriz(perfil_low)
                    if desc_mat:
                        cur.execute("""
                            INSERT INTO perfiles
                            (empresa, nit, operacion, perfil, archivo_destino, tipo_modulo, rol_base, paquete)
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                        """, (
                            empresa_nombre,
                            empresa_id,
                            desc_mat.get('operacion', desc_mat.get('paquete')),
                            perfil_low,
                            desc_mat.get('archivo', 'A_dashboard_universal.html'),
                            desc_mat.get('tipo_modulo', 'operativo'),
                            desc_mat.get('rol_base', 'operador'),
                            desc_mat.get('paquete')
                        ))
                        id_perfil = cur.lastrowid

            modulos_habilitados_json = None
            modulos_validados_usr = []
            if perfil_low == 'administrador_operaciones':
                _, controladores_empresa = _obtener_paquetes_y_controladores_empresa(
                    cur,
                    empresa_id,
                    matriz_override=matriz
                )
                claves_autorizadas_emp = {c['clave'] for c in controladores_empresa}

                for item_m in modulos_usr_raw:
                    c_canon = normalizar_clave_controlador(item_m)
                    if c_canon and (c_canon in claves_autorizadas_emp or str(empresa_id) == '901811727'):
                        if c_canon not in modulos_validados_usr:
                            modulos_validados_usr.append(c_canon)

                modulos_habilitados_json = json.dumps(modulos_validados_usr, ensure_ascii=False)

            if accion == 'crear':
                raw_password = d.get('password')
                if not raw_password:
                    mysql.connection.rollback()
                    return jsonify(success=False, message="La contraseña es obligatoria para crear el usuario."), 400

                pw = bcrypt.generate_password_hash(raw_password).decode('utf-8')

                cur.execute(
                    "SELECT id FROM usuarios WHERE cedula = %s AND empresa_id = %s FOR UPDATE",
                    (cedula, empresa_id)
                )
                if cur.fetchone():
                    mysql.connection.rollback()
                    return jsonify(success=False, message="Ya existe un usuario con esa cédula en esta empresa.")

                cur.execute("""
                    INSERT INTO usuarios (
                        cedula, nombre, password, perfil, id_perfil,
                        empresa_id, empresa, telegram_id, telefono, email, modulos_habilitados_usuario
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """, (
                    cedula,
                    str(d.get('nombre') or '').strip(),
                    pw,
                    perfil_nombre,
                    id_perfil,
                    empresa_id,
                    empresa_nombre,
                    None,
                    d.get('telefono'),
                    str(d.get('email') or '').strip() or None,
                    modulos_habilitados_json
                ))
                msg = "Usuario creado exitosamente."

            else:
                cur.execute("""
                    SELECT id, telefono, telegram_id, empresa, id_perfil, email
                    FROM usuarios
                    WHERE cedula = %s AND empresa_id = %s
                    FOR UPDATE
                """, (cedula, empresa_id))
                row = cur.fetchone()
                if not row:
                    mysql.connection.rollback()
                    return jsonify(success=False, message="Usuario no encontrado o no pertenece a la empresa indicada.")

                nuevo_telefono = d.get('telefono')
                telefono_actual = row.get('telefono')

                if str(telefono_actual or '') != str(nuevo_telefono or ''):
                    telegram_id_final = None
                elif 'telegram_id' in d:
                    tg_raw = str(d.get('telegram_id') or '').strip()
                    telegram_id_final = tg_raw if tg_raw else None
                else:
                    telegram_id_final = row.get('telegram_id')

                email_final = (
                    str(d.get('email') or '').strip() or None
                    if 'email' in d
                    else row.get('email')
                )

                query = """
                    UPDATE usuarios
                    SET nombre = %s,
                        perfil = %s,
                        id_perfil = %s,
                        telegram_id = %s,
                        telefono = %s,
                        email = %s,
                        empresa = %s,
                        modulos_habilitados_usuario = %s
                """
                params = [
                    str(d.get('nombre') or '').strip(),
                    perfil_nombre,
                    id_perfil,
                    telegram_id_final,
                    nuevo_telefono,
                    email_final,
                    empresa_nombre,
                    modulos_habilitados_json
                ]

                if d.get('password'):
                    query += ", password = %s"
                    params.append(bcrypt.generate_password_hash(d.get('password')).decode('utf-8'))

                query += " WHERE cedula = %s AND empresa_id = %s"
                params.extend([cedula, empresa_id])

                cur.execute(query, tuple(params))

                if str(session.get('usuario_id') or '') == str(row['id']) and str(session.get('empresa_id') or '') == str(empresa_id):
                    session['perfil'] = perfil_nombre
                    session['nombre_perfil'] = perfil_nombre
                    session['modulos_habilitados_usuario'] = modulos_validados_usr

                msg = "Usuario actualizado exitosamente."

            registrar_operacion_bqa(
                cur,
                'GESTION_USUARIO',
                {
                    'operacion_crud': accion,
                    'cedula': cedula,
                    'nombre': d.get('nombre'),
                    'perfil': perfil_nombre,
                    'id_perfil': id_perfil,
                    'empresa_id': empresa_id,
                    'modulos_habilitados_usuario': modulos_validados_usr if perfil_low == 'administrador_operaciones' else None
                },
                empresa_override=empresa_nombre,
                empresa_id_override=empresa_id
            )
            mysql.connection.commit()
            return jsonify(success=True, message=msg)
        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia_mysql(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify(success=False, message=str(e)), 500
        finally:
            cur.close()
    return jsonify(success=False, message="Error de concurrencia."), 500


@bp_admin.route('/gestionar_perfil', methods=['POST'])
@login_required_custom
@admin_corporativo_required
def gestionar_perfil():
    """
    CRUD de Perfiles desacoplado dinámicamente de MATRIZ_MAESTRA (soporta cualquier
    paquete existente o nuevo sin listas rígidas quemadas), garantizando sincronización
    de la razón social y depuración segura de perfiles duplicados sin afectar usuarios activos.
    """
    d = request.form
    accion = str(d.get('accion') or 'crear').strip().lower()
    nit = str(d.get('nit') or '').strip()
    if not nit:
        return jsonify(success=False, message="Falta NIT de empresa (Validación Multi-Tenant requerida)."), 400

    matriz = _obtener_matriz_activa(refrescar=True)

    if accion == 'eliminar':
        id_pf = d.get('id')
        if not id_pf:
            return jsonify(success=False, message="Falta ID del perfil a eliminar."), 400
        for intento in range(3):
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            try:
                cur.execute("SELECT id, perfil FROM perfiles WHERE id = %s AND nit = %s FOR UPDATE", (id_pf, nit))
                row_pf = cur.fetchone()
                if not row_pf:
                    mysql.connection.rollback()
                    return jsonify(success=False, message="Perfil no encontrado para el NIT indicado."), 404

                cur.execute(
                    "SELECT COUNT(*) AS otros FROM perfiles "
                    "WHERE nit = %s AND LOWER(TRIM(perfil)) = LOWER(TRIM(%s)) AND id <> %s FOR UPDATE",
                    (nit, row_pf['perfil'], id_pf)
                )
                row_otros = cur.fetchone()
                hay_otro_equivalente = bool(row_otros and int(row_otros.get('otros') or 0) > 0)

                if hay_otro_equivalente:
                    cur.execute(
                        "SELECT COUNT(*) AS cnt FROM usuarios WHERE empresa_id = %s AND id_perfil = %s",
                        (nit, id_pf)
                    )
                else:
                    cur.execute(
                        "SELECT COUNT(*) AS cnt FROM usuarios "
                        "WHERE empresa_id = %s AND (id_perfil = %s OR LOWER(TRIM(perfil)) = LOWER(TRIM(%s)))",
                        (nit, id_pf, row_pf['perfil'])
                    )

                row_cnt = cur.fetchone()
                if row_cnt and int(row_cnt.get('cnt') or 0) > 0:
                    mysql.connection.rollback()
                    return jsonify(
                        success=False,
                        message=f"No se puede eliminar el perfil '{row_pf['perfil']}' porque tiene usuarios asignados en esta empresa."
                    ), 409

                cur.execute("DELETE FROM perfiles WHERE id = %s AND nit = %s", (id_pf, nit))
                registrar_operacion_bqa(
                    cur,
                    'ELIMINAR_PERFIL',
                    {'id': id_pf, 'nit': nit, 'perfil': row_pf['perfil']},
                    empresa_id_override=nit
                )
                mysql.connection.commit()
                return jsonify(success=True, message="Perfil eliminado correctamente.")
            except Exception as e:
                mysql.connection.rollback()
                if _es_error_concurrencia_mysql(e) and intento < 2:
                    time.sleep(0.4 * (intento + 1))
                    continue
                return jsonify(success=False, message=str(e)), 500
            finally:
                cur.close()
        return jsonify(success=False, message="Error de concurrencia."), 500

    perfil_nom = normalizar_nombre_perfil(d.get('perfil'))
    if not perfil_nom:
        return jsonify(success=False, message="El nombre del perfil es obligatorio."), 400

    operacion_val = str(d.get('operacion') or '').strip()
    archivo_val = str(d.get('archivo_destino') or 'panel_principal.html').strip()
    if perfil_nom == 'administrador_operaciones' and archivo_val in ('', 'panel_principal.html'):
        archivo_val = 'B_hub_operaciones.html'

    tipo_inf, rol_inf, pkg_inf = _inferir_metadatos_perfil(perfil_nom, operacion_val)
    tipo_modulo = str(d.get('tipo_modulo') or tipo_inf).strip().lower()
    rol_base = str(d.get('rol_base') or rol_inf).strip().lower()

    paquete_raw = str(d.get('paquete') if d.get('paquete') is not None else (pkg_inf or '')).strip()
    paquete_res = _resolver_paquete_desde_item(paquete_raw, matriz) if paquete_raw else ''
    paquete_val = paquete_res if (paquete_res and paquete_res in matriz) else None

    if not operacion_val and paquete_val:
        operacion_val = paquete_val

    for intento in range(3):
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        try:
            empresa_nombre = str(d.get('empresa_select') or '').strip()
            cur.execute("SELECT nombre_comercial FROM empresas WHERE nit = %s LIMIT 1", (nit,))
            row_emp_bd = cur.fetchone()
            if row_emp_bd and row_emp_bd.get('nombre_comercial'):
                empresa_nombre = str(row_emp_bd['nombre_comercial']).strip()

            if accion == 'crear':
                cur.execute(
                    "SELECT id FROM perfiles WHERE nit = %s AND operacion = %s AND perfil = %s FOR UPDATE",
                    (nit, operacion_val, perfil_nom)
                )
                if cur.fetchone():
                    mysql.connection.rollback()
                    return jsonify(success=False, message="Ya existe ese perfil para la operación y empresa seleccionadas.")
                cur.execute("""
                    INSERT INTO perfiles (empresa, nit, operacion, perfil, archivo_destino, tipo_modulo, rol_base, paquete)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """, (
                    empresa_nombre,
                    nit,
                    operacion_val,
                    perfil_nom,
                    archivo_val,
                    tipo_modulo,
                    rol_base,
                    paquete_val
                ))
            else:
                cur.execute("SELECT id FROM perfiles WHERE id = %s AND nit = %s FOR UPDATE", (d.get('id'), nit))
                if not cur.fetchone():
                    mysql.connection.rollback()
                    return jsonify(success=False, message="Perfil no encontrado para el NIT indicado."), 404
                cur.execute("""
                    UPDATE perfiles
                    SET empresa = %s,
                        operacion = %s,
                        perfil = %s,
                        archivo_destino = %s,
                        tipo_modulo = %s,
                        rol_base = %s,
                        paquete = %s
                    WHERE id = %s AND nit = %s
                """, (
                    empresa_nombre,
                    operacion_val,
                    perfil_nom,
                    archivo_val,
                    tipo_modulo,
                    rol_base,
                    paquete_val,
                    d.get('id'),
                    nit
                ))

            registrar_operacion_bqa(
                cur,
                'GESTION_PERFIL',
                {
                    'accion_perfil': accion,
                    'id': d.get('id'),
                    'nit': nit,
                    'operacion': operacion_val,
                    'perfil': perfil_nom,
                    'archivo_destino': archivo_val,
                    'tipo_modulo': tipo_modulo,
                    'rol_base': rol_base,
                    'paquete': paquete_val
                },
                empresa_override=empresa_nombre,
                empresa_id_override=nit
            )
            mysql.connection.commit()
            return jsonify(success=True, message="Perfil y metadatos de paquete procesados correctamente.")
        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia_mysql(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify(success=False, message=str(e)), 500
        finally:
            cur.close()
    return jsonify(success=False, message="Error de concurrencia."), 500


@bp_admin.route('/obtener_perfiles')
@login_required_custom
@admin_entidad_required
def obtener_perfiles():
    req_emp = request.args.get('empresa_id', '').strip()
    operacion = request.args.get('operacion', '').strip()
    empresa_id, es_corp = _resolver_empresa_objetivo_admin(req_emp)

    if not es_corp and req_emp and req_emp != empresa_id:
        return jsonify({'perfiles': []}), 403

    if not empresa_id:
        return jsonify({'perfiles': []})

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        if operacion:
            cur.execute("SELECT DISTINCT perfil FROM perfiles WHERE nit = %s AND operacion = %s", (empresa_id, operacion))
            perfiles = [row['perfil'] for row in cur.fetchall()]
        else:
            cur.execute("""
                SELECT id, perfil, operacion, archivo_destino, tipo_modulo, rol_base, paquete
                FROM perfiles
                WHERE nit = %s
                ORDER BY operacion, perfil
            """, (empresa_id,))
            perfiles = cur.fetchall()
        resp = jsonify({'perfiles': perfiles})
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception:
        return jsonify({'perfiles': []})
    finally:
        if cur:
            cur.close()


@bp_admin.route('/gestionar_proveedor', methods=['POST'])
@login_required_custom
@admin_entidad_required
def gestionar_proveedor():
    d = request.form
    req_emp = d.get('id_empresa')
    empresa_id, es_corp = _resolver_empresa_objetivo_admin(req_emp)

    if not es_corp and req_emp and str(req_emp).strip() != empresa_id:
        return jsonify(success=False, message="Acceso denegado: Inquilino no autorizado."), 403

    if not empresa_id:
        return jsonify(success=False, message="Falta ID de empresa (Validación Multi-Tenant requerida)."), 400

    for intento in range(3):
        cur = mysql.connection.cursor()
        try:
            tiene_col_emp = _proveedores_tiene_id_empresa(cur)
            if not tiene_col_emp and not es_corp:
                mysql.connection.rollback()
                return jsonify(success=False, message="Acceso restringido al Super-Tenant Corporativo."), 403

            if d.get('accion') == 'crear':
                if tiene_col_emp:
                    cur.execute(
                        "SELECT id_proveedor FROM proveedores WHERE id_proveedor = %s AND id_empresa = %s FOR UPDATE",
                        (d.get('id_proveedor'), empresa_id)
                    )
                    if cur.fetchone():
                        mysql.connection.rollback()
                        return jsonify(success=False, message="El proveedor ya está registrado para esta empresa.")
                    cur.execute("""
                        INSERT INTO proveedores (proveedor, id_proveedor, email1, email2, producto_servicio, precio, id_empresa)
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                    """, (d.get('proveedor'), d.get('id_proveedor'), d.get('email1'), d.get('email2'), 'GLP', d.get('precio') or 0, empresa_id))
                else:
                    cur.execute("SELECT id_proveedor FROM proveedores WHERE id_proveedor = %s FOR UPDATE", (d.get('id_proveedor'),))
                    if cur.fetchone():
                        mysql.connection.rollback()
                        return jsonify(success=False, message="El proveedor ya está registrado.")
                    cur.execute("""
                        INSERT INTO proveedores (proveedor, id_proveedor, email1, email2, producto_servicio, precio)
                        VALUES (%s, %s, %s, %s, %s, %s)
                    """, (d.get('proveedor'), d.get('id_proveedor'), d.get('email1'), d.get('email2'), 'GLP', d.get('precio') or 0))
            else:
                if tiene_col_emp:
                    if es_corp and not req_emp:
                        cur.execute(
                            "SELECT id_proveedor FROM proveedores WHERE id_proveedor = %s AND (id_empresa = %s OR id_empresa IS NULL OR id_empresa = 0) FOR UPDATE",
                            (d.get('id_proveedor'), empresa_id)
                        )
                        cur.execute("""
                            UPDATE proveedores SET proveedor = %s, email1 = %s, email2 = %s, precio = %s
                            WHERE id_proveedor = %s AND (id_empresa = %s OR id_empresa IS NULL OR id_empresa = 0)
                        """, (d.get('proveedor'), d.get('email1'), d.get('email2'), d.get('precio') or 0, d.get('id_proveedor'), empresa_id))
                    else:
                        cur.execute(
                            "SELECT id_proveedor FROM proveedores WHERE id_proveedor = %s AND id_empresa = %s FOR UPDATE",
                            (d.get('id_proveedor'), empresa_id)
                        )
                        cur.execute("""
                            UPDATE proveedores SET proveedor = %s, email1 = %s, email2 = %s, precio = %s
                            WHERE id_proveedor = %s AND id_empresa = %s
                        """, (d.get('proveedor'), d.get('email1'), d.get('email2'), d.get('precio') or 0, d.get('id_proveedor'), empresa_id))
                else:
                    cur.execute("SELECT id_proveedor FROM proveedores WHERE id_proveedor = %s FOR UPDATE", (d.get('id_proveedor'),))
                    cur.execute("""
                        UPDATE proveedores SET proveedor = %s, email1 = %s, email2 = %s, precio = %s
                        WHERE id_proveedor = %s
                    """, (d.get('proveedor'), d.get('email1'), d.get('email2'), d.get('precio') or 0, d.get('id_proveedor')))

            registrar_operacion_bqa(cur, 'GESTION_PROVEEDOR', d, empresa_id_override=empresa_id)
            mysql.connection.commit()
            return jsonify(success=True, message="Proveedor actualizado.")
        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia_mysql(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify(success=False, message=str(e)), 500
        finally:
            cur.close()
    return jsonify(success=False, message="Error de concurrencia."), 500


@bp_admin.route('/registrar_proveedor', methods=['POST'])
@login_required_custom
@admin_entidad_required
def registrar_proveedor():
    return gestionar_proveedor()


@bp_admin.route('/consultar_proveedores', methods=['POST'])
@login_required_custom
@admin_entidad_required
def consultar_proveedores():
    data_json = request.get_json(silent=True) or {}
    req_emp = data_json.get('empresa_id')
    empresa_id, es_corp = _resolver_empresa_objetivo_admin(req_emp)

    if not es_corp and req_emp and str(req_emp).strip() != empresa_id:
        return jsonify({"success": False, "message": "Acceso denegado a proveedores de otro inquilino."}), 403

    if not empresa_id:
        return jsonify({"success": False, "message": "Empresa no especificada"}), 400

    cur = mysql.connection.cursor()
    try:
        mysql.connection.commit()
        if _proveedores_tiene_id_empresa(cur):
            cur.execute("SELECT proveedor, id_proveedor, email1, email2 FROM proveedores WHERE id_empresa = %s", (empresa_id,))
        else:
            if not es_corp:
                return jsonify({"success": False, "proveedores": [], "message": "Acceso restringido al Super-Tenant."}), 403
            cur.execute("SELECT proveedor, id_proveedor, email1, email2 FROM proveedores")
        data = [{"proveedor": r[0], "id_proveedor": r[1], "email1": r[2], "email2": r[3]} for r in cur.fetchall()]
        resp = jsonify({"success": True, "proveedores": data})
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception as e:
        return jsonify({"success": False, "message": str(e)}), 500
    finally:
        if cur:
            cur.close()


@bp_admin.route('/gestionar_contacto', methods=['POST'])
@login_required_custom
@admin_entidad_required
def gestionar_contacto():
    d = request.form
    req_emp = d.get('id_empresa')
    empresa_id, es_corp = _resolver_empresa_objetivo_admin(req_emp)

    if not es_corp and req_emp and str(req_emp).strip() != empresa_id:
        return jsonify(success=False, message="Acceso denegado: Inquilino no autorizado."), 403

    if not empresa_id:
        return jsonify(success=False, message="Falta ID de empresa (Validación Multi-Tenant requerida)."), 400

    for intento in range(3):
        cur = mysql.connection.cursor()
        try:
            if d.get('accion') == 'crear':
                cur.execute(
                    "INSERT INTO contactos (empresa, id_empresa, area_contacto, email) VALUES (%s, %s, %s, %s)",
                    (d.get('empresa_nombre') or session.get('empresa'), empresa_id, d.get('area_contacto'), d.get('email'))
                )
            else:
                cur.execute("SELECT id FROM contactos WHERE id = %s AND id_empresa = %s FOR UPDATE", (d.get('id'), empresa_id))
                if not cur.fetchone():
                    mysql.connection.rollback()
                    return jsonify(success=False, message="Contacto no encontrado en la empresa indicada."), 404
                cur.execute(
                    "UPDATE contactos SET area_contacto = %s, email = %s WHERE id = %s AND id_empresa = %s",
                    (d.get('area_contacto'), d.get('email'), d.get('id'), empresa_id)
                )

            registrar_operacion_bqa(cur, 'GESTION_CONTACTO', d, empresa_override=d.get('empresa_nombre'), empresa_id_override=empresa_id)
            mysql.connection.commit()
            return jsonify(success=True, message="Contacto gestionado.")
        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia_mysql(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify(success=False, message=str(e)), 500
        finally:
            cur.close()
    return jsonify(success=False, message="Error de concurrencia."), 500


@bp_admin.route('/registrar_contacto', methods=['POST'])
@login_required_custom
@admin_entidad_required
def registrar_contacto():
    return gestionar_contacto()


# ==============================================================================
# GESTIÓN MAESTRA DE SEDES (CONDICIONAL A GESTIÓN ENERGÉTICA / URE_GLP)
# ==============================================================================
@bp_admin.route('/gestionar_sede', methods=['POST'])
@login_required_custom
@admin_entidad_required
def gestionar_sede():
    d = request.form
    accion = str(d.get('accion') or 'crear').strip()
    req_emp = str(d.get('id_empresa') or '').strip()
    empresa_id, es_corp = _resolver_empresa_objetivo_admin(req_emp)

    if not es_corp and req_emp and req_emp != empresa_id:
        return jsonify(success=False, message="Acceso denegado: No puede alterar sedes de otra empresa."), 403

    if not empresa_id:
        return jsonify(success=False, message="Falta ID de empresa (Validación Multi-Tenant requerida)."), 400

    fuentes_energia_raw = request.form.getlist('fuentes_energia[]') or request.form.getlist('fuentes_energia')
    tecnologia_alternativa_raw = request.form.getlist('tecnologia_alternativa[]') or request.form.getlist('tecnologia_alternativa')
    kpi_eficiencia_raw = d.get('kpi_eficiencia', '{}')

    for intento in range(3):
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        try:
            if accion == 'eliminar':
                cur.execute("SELECT id, empresa_id FROM sedes_empresas WHERE id = %s AND empresa_id = %s FOR UPDATE", (d.get('id'), empresa_id))
                row_s = cur.fetchone()
                if not row_s and es_corp:
                    cur.execute("SELECT id, empresa_id FROM sedes_empresas WHERE id = %s FOR UPDATE", (d.get('id'),))
                    row_s = cur.fetchone()
                    if row_s:
                        empresa_id = str(row_s.get('empresa_id') or '')
                if not row_s:
                    mysql.connection.rollback()
                    return jsonify(success=False, message="Sede no encontrada.")
                cur.execute("DELETE FROM sedes_empresas WHERE id = %s AND empresa_id = %s", (d.get('id'), empresa_id))
                msg = "Sede eliminada correctamente."
            else:
                es_energetica = _empresa_tiene_servicio_energetico_en_bd(cur, empresa_id)

                if es_energetica:
                    clima_val = str(d.get('clima') or '').strip() or None
                    tec_val = str(d.get('tecnologia_produccion') or '').strip() or None
                    uni_val = str(d.get('unidad_produccion') or '').strip() or None
                    fuentes_json = json.dumps(fuentes_energia_raw, ensure_ascii=False)
                    alternas_json = json.dumps(tecnologia_alternativa_raw, ensure_ascii=False)
                    kpi_val = kpi_eficiencia_raw if kpi_eficiencia_raw else '{}'
                else:
                    # Empresa únicamente SaaS: no persiste parámetros energéticos
                    clima_val = None
                    tec_val = None
                    uni_val = None
                    fuentes_json = json.dumps([], ensure_ascii=False)
                    alternas_json = json.dumps([], ensure_ascii=False)
                    kpi_val = '{}'

                nombre_emp_sede = str(d.get('empresa_nombre') or '').strip()
                if not nombre_emp_sede:
                    cur.execute("SELECT nombre_comercial FROM empresas WHERE nit = %s LIMIT 1", (empresa_id,))
                    r_e = cur.fetchone()
                    nombre_emp_sede = str((r_e.get('nombre_comercial') if r_e else '') or session.get('empresa', '')).strip()

                if accion == 'crear':
                    cur.execute("""
                        INSERT INTO sedes_empresas
                        (empresa_id, empresa_nombre, nombre_sede, tipo_sede, clima, tecnologia_produccion, unidad_produccion, fuentes_energia, tecnologia_alternativa, kpi_eficiencia)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """, (
                        empresa_id,
                        nombre_emp_sede,
                        d.get('nombre_sede'),
                        d.get('tipo_sede'),
                        clima_val,
                        tec_val,
                        uni_val,
                        fuentes_json,
                        alternas_json,
                        kpi_val
                    ))
                    msg = "Sede creada exitosamente."
                else:
                    cur.execute("SELECT id FROM sedes_empresas WHERE id = %s AND empresa_id = %s FOR UPDATE", (d.get('id'), empresa_id))
                    if not cur.fetchone():
                        mysql.connection.rollback()
                        return jsonify(success=False, message="Sede no encontrada o no pertenece a la empresa indicada."), 404
                    cur.execute("""
                        UPDATE sedes_empresas
                        SET nombre_sede = %s, tipo_sede = %s, clima = %s, tecnologia_produccion = %s, unidad_produccion = %s, fuentes_energia = %s, tecnologia_alternativa = %s, kpi_eficiencia = %s
                        WHERE id = %s AND empresa_id = %s
                    """, (
                        d.get('nombre_sede'),
                        d.get('tipo_sede'),
                        clima_val,
                        tec_val,
                        uni_val,
                        fuentes_json,
                        alternas_json,
                        kpi_val,
                        d.get('id'),
                        empresa_id
                    ))
                    msg = "Sede actualizada exitosamente."

            registrar_operacion_bqa(cur, 'GESTION_SEDE', d, empresa_override=d.get('empresa_nombre'), empresa_id_override=empresa_id)
            mysql.connection.commit()
            return jsonify(success=True, message=msg)
        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia_mysql(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify(success=False, message=str(e)), 500
        finally:
            cur.close()
    return jsonify(success=False, message="Error de concurrencia."), 500


# ==============================================================================
# RUTAS DE LECTURA (CON AISLAMIENTO ESTRICTO MULTI-TENANT, JERARQUÍA Y ANTI-CACHÉ)
# ==============================================================================
@bp_admin.route('/obtener_todas_sedes')
@login_required_custom
@admin_entidad_required
def obtener_todas_sedes():
    req_emp = request.args.get('empresa_id', '').strip()
    empresa_sesion, es_corp = _resolver_empresa_objetivo_admin(req_emp)

    if not es_corp and req_emp and req_emp != empresa_sesion:
        return jsonify(success=False, sedes=[], message="Acceso denegado a sedes de otro inquilino."), 403

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor()
        cols = [
            'id', 'empresa_id', 'empresa_nombre', 'nombre_sede', 'tipo_sede', 'clima',
            'tecnologia_produccion', 'unidad_produccion', 'fuentes_energia',
            'tecnologia_alternativa', 'kpi_eficiencia'
        ]
        if es_corp and not req_emp:
            cur.execute("""
                SELECT id, empresa_id, empresa_nombre, nombre_sede, tipo_sede, clima,
                       tecnologia_produccion, unidad_produccion, fuentes_energia,
                       tecnologia_alternativa, kpi_eficiencia
                FROM sedes_empresas
                WHERE empresa_id IS NOT NULL
                ORDER BY empresa_nombre ASC, nombre_sede ASC
            """)
        else:
            cur.execute("""
                SELECT id, empresa_id, empresa_nombre, nombre_sede, tipo_sede, clima,
                       tecnologia_produccion, unidad_produccion, fuentes_energia,
                       tecnologia_alternativa, kpi_eficiencia
                FROM sedes_empresas
                WHERE empresa_id = %s
                ORDER BY nombre_sede ASC
            """, (empresa_sesion,))
        rows = cur.fetchall()
        res = [dict(zip(cols, r)) if not isinstance(r, dict) else r for r in rows]
        resp = jsonify(success=True, sedes=res)
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    finally:
        if cur:
            cur.close()


@bp_admin.route('/obtener_todos_usuarios')
@login_required_custom
@admin_entidad_required
def obtener_todos_usuarios():
    """
    Consulta Multi-Tenant de usuarios (filtrable por `empresa_id` para despliegue
    maestro-detalle por empresa), resolviendo siempre la razón social canónica desde
    `empresas` y ordenando jerárquicamente por Rol (Administrador -> Controlador -> Operador),
    Paquete y Nombre.
    """
    req_emp = request.args.get('empresa_id', '').strip()
    empresa_sesion, es_corp = _resolver_empresa_objetivo_admin(req_emp)

    if not es_corp and req_emp and req_emp != empresa_sesion:
        return jsonify(success=False, users=[], message="Acceso denegado a usuarios de otro inquilino."), 403

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        matriz = _obtener_matriz_activa()
        orden_paquetes = list(matriz.keys())

        if es_corp and not req_emp:
            cur.execute("""
                SELECT u.id,
                       u.cedula,
                       u.nombre,
                       u.perfil,
                       u.id_perfil,
                       COALESCE(NULLIF(TRIM(e.nombre_comercial), ''), NULLIF(TRIM(u.empresa), ''), CONCAT('Empresa NIT ', u.empresa_id)) AS empresa,
                       u.empresa_id,
                       u.telegram_id,
                       u.telefono,
                       u.email,
                       u.modulos_habilitados_usuario,
                       pf.tipo_modulo AS pf_tipo_modulo,
                       pf.rol_base AS pf_rol_base,
                       pf.paquete AS pf_paquete,
                       pf.operacion AS pf_operacion
                FROM usuarios u
                LEFT JOIN empresas e
                  ON u.empresa_id = e.nit
                LEFT JOIN perfiles pf
                  ON pf.id = u.id_perfil AND pf.nit = u.empresa_id
                WHERE u.empresa_id IS NOT NULL
            """)
        else:
            cur.execute("""
                SELECT u.id,
                       u.cedula,
                       u.nombre,
                       u.perfil,
                       u.id_perfil,
                       COALESCE(NULLIF(TRIM(e.nombre_comercial), ''), NULLIF(TRIM(u.empresa), ''), CONCAT('Empresa NIT ', u.empresa_id)) AS empresa,
                       u.empresa_id,
                       u.telegram_id,
                       u.telefono,
                       u.email,
                       u.modulos_habilitados_usuario,
                       pf.tipo_modulo AS pf_tipo_modulo,
                       pf.rol_base AS pf_rol_base,
                       pf.paquete AS pf_paquete,
                       pf.operacion AS pf_operacion
                FROM usuarios u
                LEFT JOIN empresas e
                  ON u.empresa_id = e.nit
                LEFT JOIN perfiles pf
                  ON pf.id = u.id_perfil AND pf.nit = u.empresa_id
                WHERE u.empresa_id = %s
            """, (empresa_sesion,))

        rows = cur.fetchall() or []
        res = []
        for r in rows:
            item = dict(r)
            pf_tipo = item.pop('pf_tipo_modulo', None)
            pf_rol = item.pop('pf_rol_base', None)
            pf_pkg = item.pop('pf_paquete', None)
            pf_op = item.pop('pf_operacion', None)

            item['empresa_id'] = str(item['empresa_id']).strip() if item.get('empresa_id') is not None else ''
            item['empresa'] = str(item.get('empresa') or '').strip()
            perfil_norm = normalizar_nombre_perfil(item.get('perfil'))
            item['perfil'] = perfil_norm

            tipo_inf, rol_inf, pkg_inf = _inferir_metadatos_perfil(perfil_norm, pf_op or '')
            rol_final = str(pf_rol or rol_inf or 'operador').strip().lower()
            tipo_final = str(pf_tipo or tipo_inf or 'operativo').strip().lower()

            pkg_candidato = str(pf_pkg or pkg_inf or '').strip()
            pkg_canon = _resolver_paquete_desde_item(pkg_candidato or pf_op, matriz) if (pkg_candidato or pf_op) else ''
            paquete_final = pkg_canon if pkg_canon else (pkg_candidato.upper() if pkg_candidato else None)

            grupo_ord, grupo_lbl = _clasificar_grupo_perfil(
                paquete=paquete_final,
                operacion=pf_op or '',
                rol_base=rol_final,
                perfil_nombre=perfil_norm,
                orden_paquetes=orden_paquetes
            )

            item['tipo_modulo'] = tipo_final
            item['rol_base'] = rol_final
            item['paquete'] = paquete_final
            item['grupo_orden'] = grupo_ord
            item['grupo_etiqueta'] = grupo_lbl

            permisos_limpios = []
            for m_it in parsear_json_lista(item.get('modulos_habilitados_usuario')):
                c_it = normalizar_clave_controlador(m_it)
                if c_it and c_it not in permisos_limpios:
                    permisos_limpios.append(c_it)
            item['modulos_habilitados_usuario'] = permisos_limpios
            res.append(item)

        res.sort(key=lambda u: (
            str(u.get('empresa') or '').lower(),
            str(u.get('empresa_id') or ''),
            _orden_jerarquico_rol_base(u.get('rol_base'), u.get('perfil')),
            int(u.get('grupo_orden', 99)),
            str(u.get('perfil') or '').lower(),
            str(u.get('nombre') or '').lower()
        ))

        resp = jsonify(success=True, users=res)
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    finally:
        if cur:
            cur.close()


@bp_admin.route('/obtener_todos_proveedores')
@login_required_custom
@admin_entidad_required
def obtener_todos_proveedores():
    req_emp = request.args.get('empresa_id', '').strip()
    empresa_sesion, es_corp = _resolver_empresa_objetivo_admin(req_emp)

    if not es_corp and req_emp and req_emp != empresa_sesion:
        return jsonify(success=False, providers=[], message="Acceso denegado a proveedores de otro inquilino."), 403

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor()
        tiene_col_emp = _proveedores_tiene_id_empresa(cur)
        if tiene_col_emp:
            if es_corp and not req_emp:
                cur.execute("""
                    SELECT id_proveedor, proveedor, email1, email2, precio, id_empresa
                    FROM proveedores
                    ORDER BY proveedor ASC
                """)
            else:
                cur.execute("""
                    SELECT id_proveedor, proveedor, email1, email2, precio, id_empresa
                    FROM proveedores
                    WHERE id_empresa = %s
                    ORDER BY proveedor ASC
                """, (empresa_sesion,))
            cols = ['id_proveedor', 'proveedor', 'email1', 'email2', 'precio', 'id_empresa']
        else:
            if not es_corp:
                return jsonify(success=False, providers=[], message="Acceso restringido al Super-Tenant."), 403
            cur.execute("SELECT id_proveedor, proveedor, email1, email2, precio FROM proveedores ORDER BY proveedor ASC")
            cols = ['id_proveedor', 'proveedor', 'email1', 'email2', 'precio']

        rows = cur.fetchall()
        res = [dict(zip(cols, r)) if not isinstance(r, dict) else r for r in rows]
        resp = jsonify(success=True, providers=res)
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    finally:
        if cur:
            cur.close()


@bp_admin.route('/obtener_todos_contactos')
@login_required_custom
@admin_entidad_required
def obtener_todos_contactos():
    req_emp = request.args.get('empresa_id', '').strip()
    empresa_sesion, es_corp = _resolver_empresa_objetivo_admin(req_emp)

    if not es_corp and req_emp and req_emp != empresa_sesion:
        return jsonify(success=False, contacts=[], message="Acceso denegado a contactos de otro inquilino."), 403

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor()
        cols = ['id', 'empresa', 'id_empresa', 'area_contacto', 'email']
        if es_corp and not req_emp:
            cur.execute("""
                SELECT id, empresa, id_empresa, area_contacto, email
                FROM contactos
                WHERE id_empresa IS NOT NULL
                ORDER BY empresa ASC, area_contacto ASC
            """)
        else:
            cur.execute("""
                SELECT id, empresa, id_empresa, area_contacto, email
                FROM contactos
                WHERE id_empresa = %s
                ORDER BY area_contacto ASC
            """, (empresa_sesion,))
        rows = cur.fetchall()
        res = [dict(zip(cols, r)) if not isinstance(r, dict) else r for r in rows]
        resp = jsonify(success=True, contacts=res)
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    finally:
        if cur:
            cur.close()


@bp_admin.route('/obtener_todos_perfiles')
@login_required_custom
@admin_entidad_required
def obtener_todos_perfiles():
    """
    Consulta Multi-Tenant de perfiles (filtrable por `empresa_id` para despliegue
    maestro-detalle por empresa), resolviendo nombres comerciales vacíos vía
    `LEFT JOIN empresas`, enriqueciendo metadatos contra `MATRIZ_MAESTRA`,
    identificando filas duplicadas/usuarios asignados y ordenando jerárquicamente.
    """
    req_emp = request.args.get('empresa_id', '').strip()
    empresa_sesion, es_corp = _resolver_empresa_objetivo_admin(req_emp)

    if not es_corp and req_emp and req_emp != empresa_sesion:
        return jsonify(success=False, profiles=[], message="Acceso denegado a perfiles de otro inquilino."), 403

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        matriz = _obtener_matriz_activa()
        orden_paquetes = list(matriz.keys())

        if es_corp and not req_emp:
            cur.execute("""
                SELECT p.id,
                       COALESCE(NULLIF(TRIM(e.nombre_comercial), ''), NULLIF(TRIM(p.empresa), ''), CONCAT('Empresa NIT ', p.nit)) AS empresa,
                       p.nit,
                       p.operacion,
                       p.perfil,
                       p.archivo_destino,
                       p.tipo_modulo,
                       p.rol_base,
                       p.paquete
                FROM perfiles p
                LEFT JOIN empresas e
                  ON p.nit = e.nit
                WHERE p.nit IS NOT NULL
            """)
            rows = cur.fetchall() or []

            cur.execute("""
                SELECT id, empresa_id, id_perfil, perfil
                FROM usuarios
                WHERE empresa_id IS NOT NULL
            """)
            usuarios_rows = cur.fetchall() or []
        else:
            cur.execute("""
                SELECT p.id,
                       COALESCE(NULLIF(TRIM(e.nombre_comercial), ''), NULLIF(TRIM(p.empresa), ''), CONCAT('Empresa NIT ', p.nit)) AS empresa,
                       p.nit,
                       p.operacion,
                       p.perfil,
                       p.archivo_destino,
                       p.tipo_modulo,
                       p.rol_base,
                       p.paquete
                FROM perfiles p
                LEFT JOIN empresas e
                  ON p.nit = e.nit
                WHERE p.nit = %s
            """, (empresa_sesion,))
            rows = cur.fetchall() or []

            cur.execute("""
                SELECT id, empresa_id, id_perfil, perfil
                FROM usuarios
                WHERE empresa_id = %s
            """, (empresa_sesion,))
            usuarios_rows = cur.fetchall() or []

        usuarios_por_nit = {}
        for u_row in usuarios_rows:
            u_nit = str(u_row.get('empresa_id') or '').strip()
            if not u_nit:
                continue
            usuarios_por_nit.setdefault(u_nit, []).append({
                'id_perfil': u_row.get('id_perfil'),
                'perfil_low': str(u_row.get('perfil') or '').strip().lower(),
                'perfil_norm': normalizar_nombre_perfil(u_row.get('perfil')).lower()
            })

        conteo_nombre_por_nit = {}
        preliminares = []

        for r in rows:
            nit_str = str(r.get('nit') or '').strip()
            perfil_raw = str(r.get('perfil') or '').strip()
            operacion_raw = str(r.get('operacion') or '').strip()

            tipo_inf, rol_inf, pkg_inf = _inferir_metadatos_perfil(perfil_raw, operacion_raw)

            tipo_final = str(r.get('tipo_modulo') or tipo_inf or 'operativo').strip().lower()
            rol_final = str(r.get('rol_base') or rol_inf or 'operador').strip().lower()

            pkg_bd = str(r.get('paquete') or '').strip()
            pkg_res = _resolver_paquete_desde_item(pkg_bd or operacion_raw, matriz)
            paquete_final = pkg_res if pkg_res else (pkg_bd.upper() if pkg_bd else (pkg_inf if pkg_inf else None))

            if perfil_raw.lower() in ('administrador_operaciones', 'admin_general', 'gerente_bqa'):
                tipo_final = 'administrativo'
                rol_final = 'administrador'
                paquete_final = None

            grupo_ord, grupo_lbl = _clasificar_grupo_perfil(
                paquete=paquete_final,
                operacion=operacion_raw,
                rol_base=rol_final,
                perfil_nombre=perfil_raw,
                orden_paquetes=orden_paquetes
            )

            clave_dup = (nit_str, perfil_raw.lower())
            conteo_nombre_por_nit[clave_dup] = conteo_nombre_por_nit.get(clave_dup, 0) + 1

            preliminares.append({
                'id': r.get('id'),
                'empresa': str(r.get('empresa') or '').strip(),
                'nit': nit_str,
                'operacion': operacion_raw,
                'perfil': perfil_raw,
                'archivo_destino': str(r.get('archivo_destino') or '').strip(),
                'tipo_modulo': tipo_final,
                'rol_base': rol_final,
                'paquete': paquete_final,
                'grupo_orden': grupo_ord,
                'grupo_etiqueta': grupo_lbl
            })

        res = []
        for item in preliminares:
            nit_str = item['nit']
            p_low = item['perfil'].lower()
            p_norm = normalizar_nombre_perfil(item['perfil']).lower()
            es_dup = conteo_nombre_por_nit.get((nit_str, p_low), 0) > 1

            lista_usr_emp = usuarios_por_nit.get(nit_str, [])
            asignados = 0
            for u_info in lista_usr_emp:
                uid_pf = u_info['id_perfil']
                if es_dup:
                    if uid_pf is not None and str(uid_pf) == str(item['id']):
                        asignados += 1
                else:
                    if (uid_pf is not None and str(uid_pf) == str(item['id'])) or u_info['perfil_low'] == p_low or u_info['perfil_norm'] == p_norm:
                        asignados += 1

            item['es_duplicado'] = es_dup
            item['usuarios_asignados'] = asignados
            res.append(item)

        res.sort(key=lambda p: (
            str(p.get('empresa') or '').lower(),
            str(p.get('nit') or ''),
            int(p.get('grupo_orden', 99)),
            str(p.get('grupo_etiqueta') or ''),
            _orden_jerarquico_rol_base(p.get('rol_base'), p.get('perfil')),
            str(p.get('perfil') or '').lower(),
            int(p.get('id') or 0)
        ))

        resp = jsonify(success=True, profiles=res)
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    finally:
        if cur:
            cur.close()


@bp_admin.route('/obtener_periodo', methods=['POST'])
@login_required_custom
@admin_entidad_required
def obtener_periodo():
    p = request.form.get('periodo')
    return jsonify({
        'success': True,
        'periodo': p,
        'fecha_inicio': request.form.get('fecha_inicio'),
        'fecha_fin': request.form.get('fecha_fin')
    })


@bp_admin.route('/obtener_modulos_empresa', methods=['POST'])
@login_required_custom
@admin_entidad_required
def obtener_modulos_empresa():
    req_nit = str(request.form.get('nit') or '').strip()
    nit, es_corp = _resolver_empresa_objetivo_admin(req_nit)

    if not es_corp and req_nit and req_nit != nit:
        return jsonify(success=False, modulos=[], submodulos_activos=[], paquetes_activos=[], message="Acceso denegado."), 403

    if not nit:
        return jsonify(success=False, modulos=[], submodulos_activos=[], paquetes_activos=[])

    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        mysql.connection.commit()
        matriz = _obtener_matriz_activa(refrescar=True)
        paquetes_activos, controladores_disponibles = _obtener_paquetes_y_controladores_empresa(
            cur,
            nit,
            matriz_override=matriz
        )

        cur.execute("SELECT modulo FROM modulos_empresas_autorizadas WHERE id_empresa = %s AND estatus = 'activo'", (nit,))
        modulos = [row['modulo'] for row in cur.fetchall()]

        cur.execute("SELECT submodulos_activos FROM empresas WHERE nit = %s", (nit,))
        row_emp = cur.fetchone()
        submodulos_activos = parsear_json_lista(row_emp.get('submodulos_activos')) if row_emp else []

        sub_unificados = list(dict.fromkeys(paquetes_activos + submodulos_activos + modulos))

        resp = jsonify(
            success=True,
            modulos=modulos,
            paquetes_activos=paquetes_activos,
            submodulos_activos=sub_unificados,
            controladores_disponibles=controladores_disponibles
        )
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception as e:
        return jsonify(success=False, message=str(e)), 500
    finally:
        cur.close()


@bp_admin.route('/api/obtener_rutas_modulo', methods=['GET'])
@login_required_custom
@admin_corporativo_required
def api_obtener_rutas_modulo():
    """
    Autodescubre dinámicamente las plantillas frontend (.html) y blueprints backend (.py)
    asociados a cualquier paquete o submódulo de MATRIZ_MAESTRA o del disco.
    """
    modulo_raw = request.args.get('modulo', '').strip()
    modulo_low = modulo_raw.lower()
    rutas = set()
    archivos_backend = set()

    try:
        matriz = _obtener_matriz_activa(refrescar=True)
        pkg_match = _resolver_paquete_desde_item(modulo_raw, matriz) if modulo_raw else ''

        if pkg_match and pkg_match in matriz:
            cfg_pkg = matriz[pkg_match]
            for tpl_f in cfg_pkg.get('archivos_frontend', []):
                if tpl_f:
                    rutas.add(tpl_f)
            for py_f in cfg_pkg.get('archivos_backend', []):
                if py_f:
                    archivos_backend.add(py_f)
            for pf in cfg_pkg.get('perfiles', []):
                if isinstance(pf, dict) and pf.get('archivo'):
                    rutas.add(pf['archivo'])
        elif not modulo_raw:
            for _, cfg_pkg in matriz.items():
                for tpl_f in cfg_pkg.get('archivos_frontend', []):
                    if tpl_f:
                        rutas.add(tpl_f)
                for py_f in cfg_pkg.get('archivos_backend', []):
                    if py_f:
                        archivos_backend.add(py_f)

        tpl_dir = os.path.join(current_app.root_path, 'templates')
        if os.path.isdir(tpl_dir):
            for f in os.listdir(tpl_dir):
                if not f.endswith(('.html', '.htm')):
                    continue
                if not modulo_low or modulo_low in f.lower():
                    rutas.add(f)
                    continue

                ruta_completa = os.path.join(tpl_dir, f)
                try:
                    with open(ruta_completa, 'r', encoding='utf-8', errors='ignore') as archivo:
                        for _ in range(6):
                            linea = archivo.readline()
                            if not linea:
                                break
                            up_lin = linea.upper()
                            if any(tag in up_lin for tag in ('MÓDULO:', 'MODULO:', 'SUBMÓDULO:', 'SUBMODULO:', 'PAQUETE:')):
                                if modulo_low in linea.lower() or (pkg_match and pkg_match.lower() in linea.lower()):
                                    rutas.add(f)
                                    break
                except Exception:
                    pass

        bp_dir = os.path.join(current_app.root_path, 'blueprints')
        if os.path.isdir(bp_dir):
            for f_py in os.listdir(bp_dir):
                if not f_py.endswith('.py') or f_py.startswith('__'):
                    continue
                if not modulo_low or modulo_low in f_py.lower():
                    archivos_backend.add(f_py)
                    continue
                ruta_py = os.path.join(bp_dir, f_py)
                try:
                    with open(ruta_py, 'r', encoding='utf-8', errors='ignore') as arch_py:
                        for _ in range(6):
                            linea = arch_py.readline()
                            if not linea:
                                break
                            up_lin = linea.upper()
                            if any(tag in up_lin for tag in ('MÓDULO:', 'MODULO:', 'SUBMÓDULO:', 'SUBMODULO:', 'PAQUETE:')):
                                if modulo_low in linea.lower() or (pkg_match and pkg_match.lower() in linea.lower()):
                                    archivos_backend.add(f_py)
                                    break
                except Exception:
                    pass

        rutas.add('panel_principal.html')
        rutas.add('A_dashboard_universal.html')
        rutas.add('B_hub_operaciones.html')

    except Exception as e:
        print(f"Error escaneando rutas de introspección: {e}")

    resp = jsonify(
        success=True,
        rutas=sorted(list(rutas)),
        archivos_backend=sorted(list(archivos_backend))
    )
    resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
    return resp