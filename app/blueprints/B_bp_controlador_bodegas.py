# MÓDULO: WMS | SUBMÓDULO: CONTROLADOR_BODEGAS | CONDICIÓN: OPCIONAL | TIPO: 2
# app/blueprints/B_bp_controlador_bodegas.py
import io
import re
import json
import math
import time
import unicodedata
from functools import wraps
from datetime import datetime, timedelta

import pandas as pd
import MySQLdb
import MySQLdb.cursors
from flask import (
    Blueprint,
    render_template,
    request,
    jsonify,
    session,
    redirect,
    url_for,
    flash,
    send_file,
    current_app
)

from app import mysql, bcrypt
from app.utils import (
    login_required_custom,
    empresa_tiene_paquete_activo,
    admin_operaciones_tiene_controlador
)

bp_bodegas = Blueprint('bodegas', __name__)


# ==============================================================================
# MIDDLEWARE DE AUTORIZACIÓN MULTICAPA WMS (PAQUETE PLUG & PLAY + PERMISOS GRANULARES)
# ==============================================================================
def _es_solicitud_api_wms():
    return (
        request.path.startswith('/api/')
        or request.path.startswith('/bodegas/api/')
        or request.method in ('POST', 'PUT', 'DELETE')
        or request.is_json
        or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
    )


def controlador_bodegas_required(f):
    """
    Valida autorización multicapa para el Controlador de Bodegas WMS:
    1. Desacoplado de `tipo_empresa`: verifica que el inquilino tenga activo el paquete 'WMS'
       (con bypass corporativo para el Super-Tenant 901811727).
    2. Autoriza acceso directo a `controlador_bodegas` (y alias `controlador_logistica` / `admin_general`)
       y acceso granular desde el Hub de Operaciones a `administrador_operaciones` cuando tenga
       habilitada la tarjeta `'controlador_bodegas'`.
    Devuelve HTTP 403 JSON en llamadas API/AJAX o flash + redirección segura en HTML.
    """
    @wraps(f)
    def decorated_function(*args, **kwargs):
        perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()
        tipo_empresa = str(session.get('tipo_empresa') or '').strip().lower()
        empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()

        es_corporativo = (empresa_id == '901811727' or 'webmaster' in tipo_empresa)
        es_peticion_api = _es_solicitud_api_wms()

        # 1. Validación de Paquete SaaS Plug & Play ('WMS') en el inquilino
        if not es_corporativo and not empresa_tiene_paquete_activo('WMS'):
            if es_peticion_api:
                return jsonify({
                    'status': 'error',
                    'error': 'Acceso denegado: Su empresa no tiene habilitado el paquete WMS (Bodegas).',
                    'message': 'Acceso denegado: Su empresa no tiene habilitado el paquete WMS (Bodegas).'
                }), 403
            flash('Acceso denegado: Su empresa no tiene habilitado el paquete WMS (Bodegas).', 'danger')
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('panel_principal'))

        # 2. Validación de Rol Operativo Directo o Permiso Granular en Hub de Operaciones
        perfiles_directos = {
            'controlador_bodegas',
            'controlador_logistica',
            'admin_general',
            'webmaster',
            'webmaster_admin',
            'webmaster_baqone',
            'gerente_bqa'
        }
        tiene_permiso_admin_op = (
            perfil == 'administrador_operaciones'
            and admin_operaciones_tiene_controlador('controlador_bodegas')
        )

        if not es_corporativo and perfil not in perfiles_directos and not tiene_permiso_admin_op:
            if es_peticion_api:
                return jsonify({
                    'status': 'error',
                    'error': 'Acceso denegado: Se requiere perfil de Controlador de Bodegas o permiso autorizado en Hub de Operaciones.',
                    'message': 'Acceso denegado: Se requiere perfil de Controlador de Bodegas o permiso autorizado en Hub de Operaciones.'
                }), 403
            flash('Acceso denegado: No cuenta con autorización para el módulo Controlador de Bodegas (WMS).', 'danger')
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('panel_principal'))

        return f(*args, **kwargs)
    return decorated_function


def acceso_wms_general_required(f):
    """
    Valida acceso transversal a recursos compartidos del paquete WMS
    (Manual de Operación y cierre de presencia en vivo) para Controlador,
    Operador de Bodegas, Verificador de Bodegas y Administrador de Operaciones autorizado.
    """
    @wraps(f)
    def decorated_function(*args, **kwargs):
        perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()
        tipo_empresa = str(session.get('tipo_empresa') or '').strip().lower()
        empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()

        es_corporativo = (empresa_id == '901811727' or 'webmaster' in tipo_empresa)
        es_peticion_api = _es_solicitud_api_wms()

        if not es_corporativo and not empresa_tiene_paquete_activo('WMS'):
            if es_peticion_api:
                return jsonify({
                    'status': 'error',
                    'error': 'Acceso denegado: Su empresa no tiene habilitado el paquete WMS.',
                    'message': 'Acceso denegado: Su empresa no tiene habilitado el paquete WMS.'
                }), 403
            flash('Acceso denegado: Su empresa no tiene habilitado el paquete WMS.', 'danger')
            return redirect(url_for('panel_principal'))

        perfiles_wms = {
            'controlador_bodegas',
            'controlador_logistica',
            'operador_bodegas',
            'operador_logistica',
            'verificador_bodegas',
            'verificador_logistica',
            'verificador',
            'supervisor',
            'admin_general',
            'webmaster',
            'webmaster_admin',
            'webmaster_baqone',
            'gerente_bqa'
        }
        tiene_permiso_admin_op = (
            perfil == 'administrador_operaciones'
            and admin_operaciones_tiene_controlador('controlador_bodegas')
        )

        if not es_corporativo and perfil not in perfiles_wms and not tiene_permiso_admin_op:
            if es_peticion_api:
                return jsonify({
                    'status': 'error',
                    'error': 'Acceso denegado al recurso WMS.',
                    'message': 'Acceso denegado al recurso WMS.'
                }), 403
            flash('Acceso denegado: No cuenta con perfil autorizado para el paquete WMS.', 'danger')
            return redirect(url_for('panel_principal'))

        return f(*args, **kwargs)
    return decorated_function


# ==============================================================================
# HELPERS DE CONCURRENCIA, ESQUEMA Y AUDITORÍA GLOBAL BQA-ONE (LEYES 1, 2, 5 Y 8)
# ==============================================================================
def _es_error_concurrencia(err):
    if isinstance(err, MySQLdb.OperationalError) and err.args and err.args[0] in (1213, 1205):
        return True
    txt = str(err).lower()
    return ('1213' in txt) or ('1205' in txt) or ('deadlock' in txt) or ('lock wait timeout' in txt)


def _normalizar_perfil_wms_crud(perfil_raw):
    """
    Traduce y valida los perfiles operativos permitidos dentro del CRUD interno
    de 8 usuarios WMS hacia la nomenclatura estandarizada de la Matriz Maestra.
    """
    mapa_default = {
        'operador_bodegas': 'operador_bodegas',
        'operador_logistica': 'operador_bodegas',
        'controlador_bodegas': 'controlador_bodegas',
        'controlador_logistica': 'controlador_bodegas',
        'verificador_bodegas': 'verificador_bodegas'
    }
    mapa_wms = current_app.config.setdefault('BQA_WMS_MAPA_PERFILES_CRUD', mapa_default)
    clave = str(perfil_raw or '').strip().lower()
    return mapa_wms.get(clave, '')


def _usuarios_tiene_columna_empresa(cur):
    """
    Verifica una sola vez en `current_app.config` (Ley 2: Cero Globales) si la tabla
    `usuarios` conserva la columna descriptiva `empresa`, evitando columnas obsoletas.
    """
    if 'WMS_USUARIOS_TIENE_COL_EMPRESA' not in current_app.config:
        cur.execute("SHOW COLUMNS FROM usuarios LIKE 'empresa'")
        current_app.config['WMS_USUARIOS_TIENE_COL_EMPRESA'] = bool(cur.fetchone())
    return current_app.config['WMS_USUARIOS_TIENE_COL_EMPRESA']


def _resolver_id_perfil_wms(cur, empresa_id, perfil_estandar):
    """
    Obtiene el `id` de la tabla `perfiles` para el inquilino y el rol WMS estandarizado
    (con fallback a alias histórico si la fila aún no fue renombrada en BD).
    """
    cur.execute(
        "SELECT id FROM perfiles WHERE nit = %s AND perfil = %s LIMIT 1",
        (empresa_id, perfil_estandar)
    )
    row_pf = cur.fetchone()
    if row_pf:
        return row_pf['id'] if isinstance(row_pf, dict) else row_pf[0]

    alias_fallback = None
    if perfil_estandar == 'operador_bodegas':
        alias_fallback = 'operador_logistica'
    elif perfil_estandar == 'controlador_bodegas':
        alias_fallback = 'controlador_logistica'

    if alias_fallback:
        cur.execute(
            "SELECT id FROM perfiles WHERE nit = %s AND perfil = %s LIMIT 1",
            (empresa_id, alias_fallback)
        )
        row_alias = cur.fetchone()
        if row_alias:
            return row_alias['id'] if isinstance(row_alias, dict) else row_alias[0]

    return None


def _registrar_auditoria_bodegas(cur, accion, datos_raw, empresa_id_override=None, empresa_nombre_override=None):
    """
    Registra atómicamente toda mutación del módulo WMS en `registro_operaciones_bqa_one`
    cumpliendo estrictamente con las columnas autorizadas por la Ley 8.
    """
    emp_id_str = str(empresa_id_override or session.get('empresa_id') or session.get('nit') or '0').strip()
    if not emp_id_str or emp_id_str == 'N/A':
        emp_id_str = '0'

    emp_nombre = str(
        empresa_nombre_override
        or session.get('nombre_empresa')
        or session.get('empresa')
        or ''
    ).strip()

    if (not emp_nombre or emp_nombre == 'Sistema') and emp_id_str != '0':
        cur.execute("SELECT nombre_comercial FROM empresas WHERE nit = %s LIMIT 1", (emp_id_str,))
        row_e = cur.fetchone()
        if row_e:
            emp_nombre = str(
                row_e['nombre_comercial'] if isinstance(row_e, dict) else row_e[0] or ''
            ).strip()
    if not emp_nombre:
        emp_nombre = 'Sistema'

    usr_nombre = str(session.get('nombre') or 'Sistema').strip()
    ced_usuario = str(session.get('cedula') or '').strip()

    if (not ced_usuario or ced_usuario == 'N/A') and session.get('usuario_id') and emp_id_str != '0':
        cur.execute(
            "SELECT cedula, nombre FROM usuarios WHERE id = %s AND empresa_id = %s LIMIT 1",
            (session.get('usuario_id'), emp_id_str)
        )
        row_u = cur.fetchone()
        if row_u:
            if isinstance(row_u, dict):
                ced_usuario = str(row_u.get('cedula') or 'N/A').strip()
                if usr_nombre == 'Sistema' and row_u.get('nombre'):
                    usr_nombre = str(row_u['nombre']).strip()
            else:
                ced_usuario = str(row_u[0] or 'N/A').strip()
                if usr_nombre == 'Sistema' and len(row_u) > 1 and row_u[1]:
                    usr_nombre = str(row_u[1]).strip()

    if not ced_usuario:
        ced_usuario = 'N/A'

    if isinstance(datos_raw, dict):
        payload_dict = {
            k: ('***PROTEGIDO***' if k in ('password', 'usuario_password', 'csrf_token') else v)
            for k, v in datos_raw.items()
            if k not in ('foto', 'firma', 'firma_supervisor', 'firma_verificador')
        }
    else:
        payload_dict = {'detalle': str(datos_raw)}

    payload_dict['accion'] = accion
    payload_json = json.dumps(payload_dict, ensure_ascii=False, default=str)

    cur.execute("""
        INSERT INTO registro_operaciones_bqa_one
        (empresa, empresa_id, backend_emisor, backend, datos, usuario, cedula)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
    """, (
        emp_nombre,
        emp_id_str,
        'B_bp_controlador_bodegas.py',
        'B_bp_controlador_bodegas.py',
        payload_json,
        usr_nombre,
        ced_usuario
    ))


# ==============================================================================
# MANUAL DE OPERACIÓN WMS (ACCESIBLE PARA CONTROLADOR, OPERADOR Y VERIFICADOR)
# ==============================================================================
@bp_bodegas.route('/bodegas/manual_operacion')
@login_required_custom
@acceso_wms_general_required
def manual_operacion():
    empresa_id = session.get('empresa_id') or session.get('nit') or ''
    nombre_usuario = session.get('nombre', 'Usuario')
    return render_template(
        'B_manual_operacion_wms.html',
        usuario=nombre_usuario,
        nombre=nombre_usuario,
        empresa=session.get('empresa', 'Empresa'),
        nit=str(empresa_id)
    )


# ==============================================================================
# 1. VISTA PRINCIPAL (DASHBOARD CONTROLADOR/JEFE)
# ==============================================================================
@bp_bodegas.route('/B_modulo_controlador_bodegas.html')
@login_required_custom
@controlador_bodegas_required
def control_logistica():
    empresa_id = session.get('empresa_id')
    perfil_sesion = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()
    tipo_empresa_sesion = str(session.get('tipo_empresa') or '').strip().lower()

    if not current_app.config.get('WMS_TABLAS_VERIFICADAS', False):
        cur_ddl = None
        try:
            cur_ddl = mysql.connection.cursor()
            cur_ddl.execute("""
                CREATE TABLE IF NOT EXISTS fabricantes_proveedores (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    id_empresa INT NOT NULL,
                    marca VARCHAR(100) NOT NULL,
                    operador_asignado INT NOT NULL,
                    UNIQUE KEY unique_marca_empresa (id_empresa, marca)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
            """)
            cur_ddl.execute("""
                CREATE TABLE IF NOT EXISTS configuracion_rutas_picking (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    id_empresa INT NOT NULL,
                    marca VARCHAR(100) NOT NULL,
                    secuencia_picking INT NOT NULL DEFAULT 9999,
                    UNIQUE KEY unique_ruta_marca (id_empresa, marca)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
            """)
            cur_ddl.execute("""
                CREATE TABLE IF NOT EXISTS registro_operaciones_bqa_one (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    empresa VARCHAR(200) NOT NULL,
                    empresa_id VARCHAR(50) NOT NULL,
                    backend_emisor VARCHAR(150) NULL,
                    backend VARCHAR(150) NOT NULL,
                    datos TEXT NOT NULL,
                    usuario VARCHAR(150) NOT NULL,
                    cedula VARCHAR(50) NOT NULL,
                    fecha_registro TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
            """)

            migraciones_wms = [
                "ALTER TABLE promociones_clientes ADD COLUMN nombre_componente VARCHAR(255) NULL AFTER ean_componente",
                "ALTER TABLE actas_despacho_flotacarga ADD COLUMN firma_verificador MEDIUMTEXT NULL, ADD COLUMN firma_supervisor MEDIUMTEXT NULL",
                "ALTER TABLE actas_despacho_flotacarga MODIFY COLUMN foto_evidencia MEDIUMTEXT NULL, MODIFY COLUMN firma_evidencia MEDIUMTEXT NULL"
            ]
            for sql_alt in migraciones_wms:
                try:
                    cur_ddl.execute(sql_alt)
                except Exception:
                    pass

            mysql.connection.commit()
            current_app.config['WMS_TABLAS_VERIFICADAS'] = True
        except Exception as e:
            print(f"Aviso tablas WMS: {e}")
        finally:
            if cur_ddl:
                cur_ddl.close()

    kpis = {
        'pedidos_totales': 0,
        'items_pendientes': 0,
        'items_finalizados': 0,
        'pedidos_pendientes_reales': 0,
        'velocidad_promedio': 0.0,
        'requiere_alias': 0,
        'backlog_verificacion': 0
    }

    ordenes_sin_asignar = []
    ordenes_procesadas = []
    operarios_marcas = []
    verificadores_kpis = []
    marcas_huerfanas = []
    alertas_criticas = []

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

        # KPIs Generales - Items
        cur.execute("""
            SELECT
                SUM(CASE WHEN estado_actividad NOT IN ('VERIFICADO', 'DESPACHADO', 'TERMINADO') OR estado_actividad IS NULL THEN 1 ELSE 0 END) as pendientes,
                SUM(CASE WHEN estado_actividad IN ('VERIFICADO', 'DESPACHADO') THEN 1 ELSE 0 END) as listos
            FROM picking_importacion_raw
            WHERE id_empresa = %s AND (estado_actividad != 'TERMINADO' OR estado_actividad IS NULL)
        """, (empresa_id,))
        row = cur.fetchone()
        if row:
            kpis['items_pendientes'] = int(row['pendientes'] or 0)
            kpis['items_finalizados'] = int(row['listos'] or 0)

        # KPIs Alias (Excepciones IA)
        cur.execute("""
            SELECT COUNT(*) as requiere_alias
            FROM picking_importacion_raw
            WHERE id_empresa = %s AND autorizacion_alistamiento = FALSE AND (estado_actividad = 'PENDIENTE' OR estado_actividad IS NULL)
        """, (empresa_id,))
        row_alias = cur.fetchone()
        if row_alias:
            kpis['requiere_alias'] = int(row_alias['requiere_alias'])

        # Alertas Críticas
        cur.execute("""
            SELECT
                numero_orden_origen as orden, codigo_producto, descripcion_producto,
                novedad_alistamiento, nombre_auxiliar_asignado as operario, fecha_fin_alistamiento
            FROM picking_importacion_raw
            WHERE id_empresa = %s AND novedad_alistamiento IS NOT NULL AND (estado_actividad NOT IN ('DESPACHADO', 'TERMINADO') OR estado_actividad IS NULL)
            ORDER BY fecha_fin_alistamiento DESC LIMIT 10
        """, (empresa_id,))
        alertas_criticas = cur.fetchall()

        # Órdenes SIN ASIGNAR PUERTA
        cur.execute("""
            SELECT
                numero_orden_origen as orden,
                MAX(puerta_asignada) as puerta_asignada,
                MAX(zona) as zona,
                MAX(secuencia_alistamiento) as secuencia,
                COUNT(*) as total_items,
                MAX(fecha_carga) as fecha
            FROM picking_importacion_raw
            WHERE id_empresa = %s AND puerta_asignada IS NULL AND (estado_actividad = 'PENDIENTE' OR estado_actividad IS NULL) AND autorizacion_alistamiento = TRUE
            GROUP BY numero_orden_origen
            ORDER BY MAX(secuencia_alistamiento) ASC, MAX(fecha_carga) DESC
        """, (empresa_id,))
        ordenes_sin_asignar = cur.fetchall()

        # Operarios y KPIs (Soporta conexión en vivo, asignación integral y modalidad estricta por marcas)
        cur.execute("""
            SELECT
                u.id as id_operario,
                u.nombre as nombre_operario,
                MAX(IF(TIMESTAMPDIFF(SECOND, ma.ultima_actividad, NOW()) <= 15, 1, 0)) as en_linea,
                MAX(fp_agg.marcas_asignadas) as marcas_asignadas,
                IFNULL(MAX(fp_agg.total_marcas), 0) as total_marcas,
                IFNULL(MAX(pk_op.total_asignados), 0) as total_asignados,
                IFNULL(MAX(pk_op.items_completados), 0) as items_completados,
                IFNULL(MAX(pk_op.novedades), 0) as novedades,
                IFNULL(MAX(pk_op.minutos_totales), 0) as minutos_totales
            FROM usuarios u
            LEFT JOIN monitoreo_actividad ma ON u.id = ma.id_usuario
            LEFT JOIN (
                SELECT operador_asignado,
                       GROUP_CONCAT(DISTINCT TRIM(UPPER(marca)) ORDER BY TRIM(UPPER(marca)) SEPARATOR ', ') as marcas_asignadas,
                       COUNT(DISTINCT TRIM(UPPER(marca))) as total_marcas
                FROM fabricantes_proveedores
                WHERE id_empresa = %s AND TRIM(UPPER(marca)) != 'NO EN BASE DE DATOS'
                GROUP BY operador_asignado
            ) fp_agg ON u.id = fp_agg.operador_asignado
            LEFT JOIN (
                SELECT
                    CASE
                        WHEN p.id_auxiliar_asignado IS NOT NULL THEN p.id_auxiliar_asignado
                        ELSE fp_d.operador_asignado
                    END as op_efectivo,
                    COUNT(p.id) as total_asignados,
                    SUM(CASE WHEN p.estado_actividad IN ('ALISTADO', 'VERIFICADO', 'DESPACHADO', 'FINALIZADO', 'TERMINADO') THEN 1 ELSE 0 END) as items_completados,
                    SUM(CASE WHEN p.novedad_alistamiento IS NOT NULL THEN 1 ELSE 0 END) as novedades,
                    SUM(CASE WHEN p.fecha_inicio_alistamiento IS NOT NULL AND p.fecha_fin_alistamiento IS NOT NULL
                             THEN TIMESTAMPDIFF(MINUTE, p.fecha_inicio_alistamiento, p.fecha_fin_alistamiento) ELSE 0 END) as minutos_totales
                FROM picking_importacion_raw p
                LEFT JOIN (
                    SELECT id_empresa, TRIM(UPPER(marca)) as marca_norm, MAX(operador_asignado) as operador_asignado
                    FROM fabricantes_proveedores
                    WHERE id_empresa = %s AND TRIM(UPPER(marca)) != 'NO EN BASE DE DATOS'
                    GROUP BY id_empresa, TRIM(UPPER(marca))
                ) fp_d ON TRIM(UPPER(p.marca)) = fp_d.marca_norm AND p.id_empresa = fp_d.id_empresa
                WHERE p.id_empresa = %s
                  AND p.puerta_asignada IS NOT NULL
                  AND (p.estado_actividad IS NULL OR p.estado_actividad NOT IN ('TERMINADO', 'PROMO_HUERFANA'))
                  AND (p.id_auxiliar_asignado IS NOT NULL OR fp_d.operador_asignado IS NOT NULL)
                GROUP BY op_efectivo
            ) pk_op ON u.id = pk_op.op_efectivo
            WHERE u.empresa_id = %s AND u.perfil IN ('operador_bodegas', 'operador_logistica')
            GROUP BY u.id, u.nombre
            ORDER BY en_linea DESC, u.nombre ASC
        """, (empresa_id, empresa_id, empresa_id, empresa_id))
        operarios_marcas_raw = cur.fetchall()

        for op in operarios_marcas_raw:
            op_dict = dict(op)
            asignados = int(op_dict['total_asignados'] or 0)
            completados = int(op_dict['items_completados'] or 0)
            novedades = int(op_dict['novedades'] or 0)
            mins = float(op_dict['minutos_totales'] or 0)

            op_dict['avance_porcentaje'] = round((completados / asignados) * 100) if asignados > 0 else 0
            op_dict['velocidad'] = round(completados / mins, 2) if mins > 0 else 0.0
            op_dict['indice_novedades'] = round((novedades / completados) * 100, 1) if completados > 0 else 0.0
            op_dict['en_linea'] = int(op_dict.get('en_linea', 0))

            operarios_marcas.append(op_dict)

        # KPIs Verificadores: Trae a TODOS los verificadores del inquilino e indica conexión
        cur.execute("""
            SELECT
                u.id as id_verificador,
                u.nombre as nombre_verificador,
                IF(TIMESTAMPDIFF(SECOND, ma.ultima_actividad, NOW()) <= 15, 1, 0) as en_linea,
                COUNT(p.id) as total_verificados,
                SUM(CASE WHEN p.cajas_alistadas != p.cajas_verificadas OR p.unidades_alistadas != p.unidades_verificadas THEN 1 ELSE 0 END) as discrepancias
            FROM usuarios u
            LEFT JOIN monitoreo_actividad ma ON u.id = ma.id_usuario
            LEFT JOIN picking_importacion_raw p ON p.id_verificador = u.id AND p.id_empresa = %s AND p.fecha_verificacion >= DATE_SUB(NOW(), INTERVAL 14 HOUR)
            WHERE u.empresa_id = %s
              AND u.perfil IN ('verificador', 'verificador_bodegas', 'supervisor', 'controlador_bodegas', 'controlador_logistica')
            GROUP BY u.id, u.nombre, ma.ultima_actividad
            ORDER BY en_linea DESC, total_verificados DESC
        """, (empresa_id, empresa_id))
        verificadores_raw = cur.fetchall()

        for v in verificadores_raw:
            v_dict = dict(v)
            verificados = int(v_dict['total_verificados'] or 0)
            discrepancias = int(v_dict['discrepancias'] or 0)
            v_dict['indice_discrepancia'] = round((discrepancias / verificados) * 100, 1) if verificados > 0 else 0.0
            v_dict['en_linea'] = int(v_dict.get('en_linea', 0))

            # Subconsulta estrictamente aislada por id_empresa = %s (Ley 1)
            cur.execute("""
                SELECT COUNT(p2.id) as total_items_ordenes_tocadas
                FROM picking_importacion_raw p2
                WHERE p2.id_empresa = %s
                  AND p2.numero_orden_origen IN (
                      SELECT DISTINCT numero_orden_origen
                      FROM picking_importacion_raw
                      WHERE id_verificador = %s
                        AND id_empresa = %s
                        AND fecha_verificacion >= DATE_SUB(NOW(), INTERVAL 14 HOUR)
                  )
            """, (empresa_id, v_dict['id_verificador'], empresa_id))
            row_total = cur.fetchone()
            total_items_ordenes = row_total['total_items_ordenes_tocadas'] if row_total else 0

            v_dict['avance_porcentaje'] = round((verificados / total_items_ordenes) * 100) if total_items_ordenes > 0 else 0
            v_dict['items_verificados'] = verificados

            verificadores_kpis.append(v_dict)

        # Backlog de Verificación
        cur.execute("""
            SELECT COUNT(id) as total_backlog
            FROM picking_importacion_raw
            WHERE id_empresa = %s AND puerta_asignada IS NOT NULL AND estado_actividad = 'ALISTADO'
        """, (empresa_id,))
        row_backlog = cur.fetchone()
        if row_backlog:
            kpis['backlog_verificacion'] = int(row_backlog['total_backlog'])

        # Marcas Huérfanas (Marcas comerciales sin operador en órdenes pendientes o activas por marca)
        cur.execute("""
            SELECT TRIM(UPPER(p.marca)) as marca, COUNT(*) as total_items
            FROM picking_importacion_raw p
            LEFT JOIN (
                SELECT id_empresa, TRIM(UPPER(marca)) as marca_norm, MAX(operador_asignado) as operador_asignado
                FROM fabricantes_proveedores
                WHERE id_empresa = %s AND TRIM(UPPER(marca)) != 'NO EN BASE DE DATOS'
                GROUP BY id_empresa, TRIM(UPPER(marca))
            ) fp ON TRIM(UPPER(p.marca)) = fp.marca_norm AND p.id_empresa = fp.id_empresa
            WHERE p.id_empresa = %s
              AND TRIM(UPPER(p.marca)) != 'NO EN BASE DE DATOS'
              AND p.id_auxiliar_asignado IS NULL
              AND fp.operador_asignado IS NULL
              AND (p.estado_actividad IS NULL OR p.estado_actividad IN ('PENDIENTE', 'ASIGNADO', 'EN_PROCESO'))
              AND p.autorizacion_alistamiento = TRUE
            GROUP BY TRIM(UPPER(p.marca))
            ORDER BY total_items DESC
        """, (empresa_id, empresa_id))
        marcas_huerfanas = cur.fetchall()

        # Órdenes ACTIVAS
        cur.execute("""
            SELECT
                numero_orden_origen as orden,
                MAX(puerta_asignada) as puerta_asignada,
                MAX(id_vehiculo) as id_vehiculo,
                MAX(zona) as zona,
                MAX(secuencia_alistamiento) as secuencia,
                COUNT(*) as total_items,
                SUM(CASE WHEN estado_actividad IN ('ALISTADO', 'VERIFICADO', 'DESPACHADO', 'TERMINADO') THEN 1 ELSE 0 END) as items_listos,
                SUM(CASE WHEN estado_actividad IN ('VERIFICADO', 'DESPACHADO', 'TERMINADO') THEN 1 ELSE 0 END) as items_verificados,
                SUM(CASE WHEN estado_actividad IN ('DESPACHADO', 'TERMINADO') THEN 1 ELSE 0 END) as items_despachados,
                MIN(fecha_inicio_alistamiento) as inicio,
                MAX(fecha_fin_alistamiento) as fin,
                SUM(CASE WHEN fecha_inicio_alistamiento IS NOT NULL AND fecha_fin_alistamiento IS NOT NULL THEN TIMESTAMPDIFF(MINUTE, fecha_inicio_alistamiento, fecha_fin_alistamiento) ELSE 0 END) as minutos_totales
            FROM picking_importacion_raw
            WHERE id_empresa = %s AND puerta_asignada IS NOT NULL AND (estado_actividad IS NULL OR estado_actividad != 'PROMO_HUERFANA')
            GROUP BY numero_orden_origen
            HAVING SUM(CASE WHEN estado_actividad IN ('PENDIENTE', 'ASIGNADO', 'EN_PROCESO', 'ALISTADO', 'VERIFICADO', 'DESPACHADO', 'TERMINADO') THEN 1 ELSE 0 END) > 0
        """, (empresa_id,))
        raw_ordenes = cur.fetchall()

        activos = []
        finalizados = []
        ahora = datetime.now()

        total_items_speed = 0
        total_mins_speed = 0

        for o in raw_ordenes:
            total_it = int(o['total_items'] or 0)
            it_listos = int(o['items_listos'] or 0)
            it_verif = int(o['items_verificados'] or 0)
            it_desp = int(o['items_despachados'] or 0)

            es_alistado = (it_listos == total_it) and (total_it > 0)
            es_verificado = (it_verif == total_it) and (total_it > 0)
            es_despachado = (it_desp == total_it) and (total_it > 0)

            o['velocidad'] = 0.0
            mins = float(o['minutos_totales'] or 0)
            if mins > 0:
                o['velocidad'] = round(it_listos / mins, 2)
                total_items_speed += it_listos
                total_mins_speed += mins
            elif it_listos > 0 and o['inicio']:
                try:
                    inicio_dt = o['inicio'] if isinstance(o['inicio'], datetime) else datetime.strptime(str(o['inicio']), '%Y-%m-%d %H:%M:%S')
                    elapsed = (ahora - inicio_dt).total_seconds() / 60.0
                    if elapsed > 0:
                        o['velocidad'] = round(it_listos / elapsed, 2)
                        total_items_speed += it_listos
                        total_mins_speed += elapsed
                except Exception:
                    pass

            o['duracion_str'] = "--:--"
            if es_alistado and o['inicio'] and o['fin']:
                try:
                    inicio_dt = o['inicio'] if isinstance(o['inicio'], datetime) else datetime.strptime(str(o['inicio']), '%Y-%m-%d %H:%M:%S')
                    fin_dt = o['fin'] if isinstance(o['fin'], datetime) else datetime.strptime(str(o['fin']), '%Y-%m-%d %H:%M:%S')
                    diff = fin_dt - inicio_dt
                    horas = int(diff.total_seconds()) // 3600
                    minutos = (int(diff.total_seconds()) % 3600) // 60
                    segundos = int(diff.total_seconds()) % 60
                    o['duracion_str'] = f"{horas:02}:{minutos:02}:{segundos:02}"
                except Exception:
                    pass

            if es_despachado:
                o['estado_visual'] = 'DESPACHADO'
                o['color_fila'] = '#f0fdf4'
                try:
                    fecha_cierre = o['fin'] if isinstance(o['fin'], datetime) else (datetime.strptime(str(o['fin']), '%Y-%m-%d %H:%M:%S') if o['fin'] else ahora)
                    if (ahora - fecha_cierre) < timedelta(hours=24):
                        finalizados.append(o)
                except Exception:
                    finalizados.append(o)
            elif es_verificado:
                o['estado_visual'] = 'VERIFICADO'
                o['color_fila'] = '#f0fdf4'
                try:
                    fecha_cierre = o['fin'] if isinstance(o['fin'], datetime) else (datetime.strptime(str(o['fin']), '%Y-%m-%d %H:%M:%S') if o['fin'] else ahora)
                    if (ahora - fecha_cierre) < timedelta(hours=24):
                        finalizados.append(o)
                except Exception:
                    finalizados.append(o)
            elif es_alistado:
                o['estado_visual'] = 'ALISTADO'
                o['color_fila'] = '#eff6ff'
                activos.append(o)
            else:
                o['estado_visual'] = 'EN_PROCESO'
                if o['velocidad'] > 0 and o['velocidad'] < 1.0:
                    o['color_fila'] = '#fef2f2'
                elif o['velocidad'] >= 1.0:
                    o['color_fila'] = '#fefce8'
                else:
                    o['color_fila'] = '#ffffff'
                activos.append(o)

            if o['inicio'] and o['estado_visual'] not in ['TERMINADO', 'DESPACHADO', 'VERIFICADO', 'ALISTADO']:
                try:
                    inicio_dt = o['inicio'] if isinstance(o['inicio'], datetime) else datetime.strptime(str(o['inicio']), '%Y-%m-%d %H:%M:%S')
                    o['segundos_transcurridos'] = int((ahora - inicio_dt).total_seconds())
                except Exception:
                    o['segundos_transcurridos'] = 0
            else:
                o['segundos_transcurridos'] = None

        kpis['pedidos_pendientes_reales'] = len(ordenes_sin_asignar) + len(activos)
        kpis['pedidos_totales'] = kpis['pedidos_pendientes_reales']

        if total_mins_speed > 0:
            kpis['velocidad_promedio'] = round(total_items_speed / total_mins_speed, 2)

        def safe_date(val):
            if isinstance(val, datetime):
                return val
            if val:
                try:
                    return datetime.strptime(str(val), '%Y-%m-%d %H:%M:%S')
                except Exception:
                    pass
            return datetime.min

        activos.sort(key=lambda x: (int(x['secuencia'] if x['secuencia'] is not None else 0), safe_date(x['inicio'])), reverse=False)
        finalizados.sort(key=lambda x: safe_date(x['fin']), reverse=True)
        ordenes_procesadas = activos + finalizados

    except Exception as e:
        print(f"Error cargando dashboard bodegas: {e}")
    finally:
        if cur:
            cur.close()

    nombre_usuario = session.get('nombre', 'Usuario')
    es_super_tenant = (str(empresa_id or '').strip() == '901811727' or 'webmaster' in tipo_empresa_sesion)
    mostrar_volver_hub = (
        es_super_tenant
        or perfil_sesion in ('administrador_operaciones', 'admin_general')
    )

    return render_template(
        'B_modulo_controlador_bodegas.html',
        usuario=nombre_usuario,
        nombre=nombre_usuario,
        empresa=session.get('empresa', 'Empresa'),
        nit=str(empresa_id or ''),
        perfil=perfil_sesion,
        mostrar_volver_hub=mostrar_volver_hub,
        url_volver_hub='/hub_administracion/dashboard',
        kpis=kpis,
        ordenes_pendientes=ordenes_sin_asignar,
        operarios_marcas=operarios_marcas,
        verificadores_kpis=verificadores_kpis,
        marcas_huerfanas=marcas_huerfanas,
        ordenes_asignadas=ordenes_procesadas,
        alertas_criticas=alertas_criticas
    )


# ==============================================================================
# GESTIÓN DE NOVEDADES EN VIVO (SISTEMA ANDON / STOP THE LINE)
# ==============================================================================
@bp_bodegas.route('/api/bodegas/novedades_en_vivo')
@login_required_custom
@controlador_bodegas_required
def novedades_en_vivo():
    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT p.id, p.numero_orden_origen, p.codigo_producto, p.descripcion_producto,
                   p.cajas_calculadas, p.unidades_calculadas, p.cajas_alistadas, p.unidades_alistadas,
                   p.novedad_alistamiento, p.nombre_auxiliar_asignado, p.estado_actividad, p.marca
            FROM picking_importacion_raw p
            WHERE p.id_empresa = %s
              AND p.novedad_alistamiento IN ('NO_EN_BD', 'SIN_EAN', 'FALTA_EXISTENCIAS')
              AND p.estado_actividad IN ('EN_PROCESO', 'ALISTADO')
              AND (p.id_supervisor_novedad IS NULL OR p.id_supervisor_novedad = 0)
            ORDER BY p.fecha_fin_alistamiento DESC
        """, (session.get('empresa_id'),))
        data = cur.fetchall()
        mysql.connection.commit()
        resp = jsonify(data)
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception as e:
        mysql.connection.rollback()
        print(f"Error novedades en vivo: {e}")
        return jsonify([])
    finally:
        if cur:
            cur.close()


@bp_bodegas.route('/api/bodegas/resolver_novedad_vivo', methods=['POST'])
@login_required_custom
@controlador_bodegas_required
def resolver_novedad_vivo():
    data = request.get_json(silent=True) or {}
    id_row = data.get('id_row')
    accion = data.get('accion')
    empresa_id = session.get('empresa_id')
    nombre_empresa = session.get('nombre_empresa', session.get('empresa', 'Empresa'))
    tipo_empresa_actual = str(session.get('tipo_empresa') or 'general').strip() or 'general'

    if not id_row or not accion:
        return jsonify({'error': 'Datos incompletos para resolver la novedad.'}), 400

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor()

            # Bloqueo Pesimista (FOR UPDATE) previo a mutación (Leyes 1 y 5)
            cur.execute("""
                SELECT id, numero_orden_origen, marca, id_auxiliar_asignado
                FROM picking_importacion_raw
                WHERE id = %s AND id_empresa = %s FOR UPDATE
            """, (id_row, empresa_id))
            row_nov = cur.fetchone()
            if not row_nov:
                mysql.connection.rollback()
                return jsonify({'error': 'Registro no encontrado en su empresa.'}), 404

            orden_nov = row_nov[1]
            marca_ant_nov = str(row_nov[2] or '').strip().upper()
            aux_ant_nov = row_nov[3]

            if accion in ('CONFIRMAR_FALTANTE', 'CONFIRMAR_AGOTADO'):
                cur.execute("""
                    UPDATE picking_importacion_raw
                    SET estado_actividad = 'VERIFICADO',
                        cajas_alistadas = 0, unidades_alistadas = 0,
                        cajas_verificadas = 0, unidades_verificadas = 0,
                        novedad_alistamiento = 'FALTA_EXISTENCIAS',
                        autorizacion_alistamiento = TRUE,
                        id_supervisor_novedad = %s, id_verificador = NULL, fecha_verificacion = NOW()
                    WHERE id = %s AND id_empresa = %s
                """, (session.get('usuario_id'), id_row, empresa_id))

            elif accion == 'ASIGNAR_EAN':
                ean = data.get('ean')
                desc = data.get('descripcion')
                marca = data.get('marca', 'GENERICO')
                embalaje = str(data.get('unidad_embalaje', 'UND')).strip().upper()
                if embalaje not in ['CAJA', 'DISPLAY']:
                    embalaje = 'UND'

                cur.execute(
                    "SELECT id FROM productos WHERE ean = %s AND id_empresa = %s FOR UPDATE",
                    (ean, empresa_id)
                )
                cur.execute("""
                    INSERT INTO productos (id_empresa, empresa, tipo_empresa, sku, ean, producto, fabricante, unidad_embalaje)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON DUPLICATE KEY UPDATE
                    producto = VALUES(producto), fabricante = VALUES(fabricante), unidad_embalaje = VALUES(unidad_embalaje)
                """, (empresa_id, nombre_empresa, tipo_empresa_actual, ean, ean, desc, marca, embalaje))

                # Si provenía de reparto equitativo (NO EN BASE DE DATOS) en una orden por marcas
                # y pasa a una marca comercial real, liberar id_auxiliar_asignado para rutear al dueño de la marca
                limpiar_aux_por_marca = False
                if marca_ant_nov == 'NO EN BASE DE DATOS' and aux_ant_nov is not None and str(marca or '').strip().upper() != 'NO EN BASE DE DATOS':
                    cur.execute("""
                        SELECT COUNT(*) FROM picking_importacion_raw
                        WHERE numero_orden_origen = %s AND id_empresa = %s
                          AND (estado_actividad IS NULL OR estado_actividad != 'PROMO_HUERFANA')
                          AND (id_auxiliar_asignado IS NULL OR id_auxiliar_asignado != %s)
                    """, (orden_nov, empresa_id, aux_ant_nov))
                    row_cnt_modo = cur.fetchone()
                    if row_cnt_modo and int(row_cnt_modo[0] or 0) > 0:
                        limpiar_aux_por_marca = True
                    else:
                        cur.execute("""
                            SELECT datos FROM registro_operaciones_bqa_one
                            WHERE empresa_id = %s
                              AND backend = 'B_bp_controlador_bodegas.py'
                              AND datos LIKE %s
                              AND datos LIKE %s
                            ORDER BY id DESC LIMIT 5
                        """, (str(empresa_id), f'%{orden_nov}%', '%ASIGNAR_PUERTA%'))
                        es_orden_integral = False
                        for r_aud in (cur.fetchall() or []):
                            try:
                                d_aud = json.loads(r_aud[0] or '{}')
                                if str(d_aud.get('numero_orden') or '') == str(orden_nov):
                                    es_orden_integral = (d_aud.get('accion') == 'ASIGNAR_PUERTA_Y_OPERADOR_INTEGRAL')
                                    break
                            except Exception:
                                pass
                        limpiar_aux_por_marca = (not es_orden_integral)

                if limpiar_aux_por_marca:
                    cur.execute("""
                        UPDATE picking_importacion_raw
                        SET codigo_producto = %s, descripcion_producto = %s, marca = %s,
                            cajas_alistadas = 0, unidades_alistadas = 0,
                            novedad_alistamiento = NULL, autorizacion_alistamiento = TRUE,
                            estado_actividad = 'PENDIENTE', id_supervisor_novedad = %s,
                            id_auxiliar_asignado = NULL, nombre_auxiliar_asignado = NULL
                        WHERE id = %s AND id_empresa = %s
                    """, (ean, desc, marca, session.get('usuario_id'), id_row, empresa_id))
                else:
                    cur.execute("""
                        UPDATE picking_importacion_raw
                        SET codigo_producto = %s, descripcion_producto = %s, marca = %s,
                            cajas_alistadas = 0, unidades_alistadas = 0,
                            novedad_alistamiento = NULL, autorizacion_alistamiento = TRUE,
                            estado_actividad = 'PENDIENTE', id_supervisor_novedad = %s
                        WHERE id = %s AND id_empresa = %s
                    """, (ean, desc, marca, session.get('usuario_id'), id_row, empresa_id))

            elif accion == 'AUTORIZAR_CIEGAS':
                cur.execute("""
                    UPDATE picking_importacion_raw
                    SET estado_actividad = 'PENDIENTE',
                        cajas_alistadas = 0, unidades_alistadas = 0,
                        novedad_alistamiento = 'AUTORIZADO_CIEGAS',
                        autorizacion_alistamiento = TRUE,
                        id_supervisor_novedad = %s
                    WHERE id = %s AND id_empresa = %s
                """, (session.get('usuario_id'), id_row, empresa_id))

            _registrar_auditoria_bodegas(
                cur,
                'RESOLVER_NOVEDAD_VIVO',
                data,
                empresa_id_override=empresa_id,
                empresa_nombre_override=nombre_empresa
            )
            mysql.connection.commit()
            return jsonify({'status': 'success', 'message': 'Novedad resuelta y flujo liberado correctamente.'})

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'error': str(e)}), 500
        finally:
            if cur:
                cur.close()

    return jsonify({'error': 'Conflicto de concurrencia al resolver novedad.'}), 500


@bp_bodegas.route('/api/bodegas/buscar_producto_maestro')
@login_required_custom
@controlador_bodegas_required
def buscar_producto_maestro():
    q = request.args.get('q', '').strip()
    if len(q) < 3:
        return jsonify([])

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        query = """
            SELECT ean, producto, IFNULL(fabricante, 'GENERICO') as marca, IFNULL(unidad_embalaje, 'UND') as unidad_embalaje
            FROM productos
            WHERE id_empresa = %s AND (ean LIKE %s OR producto LIKE %s)
            LIMIT 30
        """
        like_q = f"%{q}%"
        cur.execute(query, (session.get('empresa_id'), like_q, like_q))
        data = cur.fetchall()
        resp = jsonify(data)
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception as e:
        print(f"Error buscar producto maestro: {e}")
        return jsonify([])
    finally:
        if cur:
            cur.close()


# ==============================================================================
# ENDPOINT DE MONITOREO EN TIEMPO REAL (DASHBOARD)
# ==============================================================================
@bp_bodegas.route('/api/bodegas/monitoreo_realtime')
@login_required_custom
@controlador_bodegas_required
def monitoreo_realtime():
    cur = None
    try:
        empresa_id = session.get('empresa_id')
        usuario_id = session.get('usuario_id')

        # --- HEARTBEAT CONTROLADOR CON AISLAMIENTO MULTI-TENANT Y RETRY (LEYES 1 Y 5) ---
        if usuario_id and empresa_id:
            for intento in range(3):
                cur_hb = None
                try:
                    cur_hb = mysql.connection.cursor()
                    cur_hb.execute("""
                        INSERT INTO monitoreo_actividad (id_usuario, ultima_actividad)
                        SELECT id, NOW() FROM usuarios WHERE id = %s AND empresa_id = %s
                        ON DUPLICATE KEY UPDATE ultima_actividad = NOW()
                    """, (usuario_id, empresa_id))
                    mysql.connection.commit()
                    break
                except Exception as e:
                    mysql.connection.rollback()
                    if _es_error_concurrencia(e) and intento < 2:
                        time.sleep(0.35 * (intento + 1))
                        continue
                    break
                finally:
                    if cur_hb:
                        cur_hb.close()

        # Refresco forzado de snapshot InnoDB para lectura en tiempo real (Ley 5)
        mysql.connection.commit()

        kpis = {
            'pedidos_totales': 0,
            'items_pendientes': 0,
            'items_finalizados': 0,
            'pedidos_pendientes_reales': 0,
            'velocidad_promedio': 0.0,
            'requiere_alias': 0,
            'backlog_verificacion': 0
        }

        operarios_marcas = []
        verificadores_kpis = []
        marcas_huerfanas = []

        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

        cur.execute("""
            SELECT
                SUM(CASE WHEN estado_actividad NOT IN ('VERIFICADO', 'DESPACHADO', 'TERMINADO') OR estado_actividad IS NULL THEN 1 ELSE 0 END) as pendientes,
                SUM(CASE WHEN estado_actividad IN ('VERIFICADO', 'DESPACHADO') THEN 1 ELSE 0 END) as listos
            FROM picking_importacion_raw
            WHERE id_empresa = %s AND (estado_actividad != 'TERMINADO' OR estado_actividad IS NULL)
        """, (empresa_id,))
        row = cur.fetchone()
        if row:
            kpis['items_pendientes'] = int(row['pendientes'] or 0)
            kpis['items_finalizados'] = int(row['listos'] or 0)

        cur.execute("""
            SELECT COUNT(*) as requiere_alias
            FROM picking_importacion_raw
            WHERE id_empresa = %s AND autorizacion_alistamiento = FALSE AND (estado_actividad = 'PENDIENTE' OR estado_actividad IS NULL)
        """, (empresa_id,))
        row_alias = cur.fetchone()
        if row_alias:
            kpis['requiere_alias'] = int(row_alias['requiere_alias'] or 0)

        cur.execute("""
            SELECT
                numero_orden_origen as orden, MAX(puerta_asignada) as puerta_asignada, MAX(zona) as zona,
                MAX(secuencia_alistamiento) as secuencia, COUNT(*) as total_items, MAX(fecha_carga) as fecha
            FROM picking_importacion_raw
            WHERE id_empresa = %s AND puerta_asignada IS NULL AND (estado_actividad = 'PENDIENTE' OR estado_actividad IS NULL) AND autorizacion_alistamiento = TRUE
            GROUP BY numero_orden_origen
            ORDER BY MAX(secuencia_alistamiento) ASC, MAX(fecha_carga) DESC
        """, (empresa_id,))

        ordenes_sin_asignar = []
        for o in cur.fetchall():
            o_clean = {
                'orden': str(o['orden']),
                'puerta_asignada': str(o['puerta_asignada']) if o['puerta_asignada'] else None,
                'zona': str(o['zona']) if o['zona'] else 'GENERAL',
                'secuencia': int(o['secuencia']) if o['secuencia'] is not None else 0,
                'total_items': int(o['total_items']),
                'fecha': o['fecha'].strftime('%Y-%m-%d %H:%M:%S') if isinstance(o['fecha'], datetime) else str(o['fecha'] or '')
            }
            ordenes_sin_asignar.append(o_clean)

        cur.execute("""
            SELECT
                u.id as id_operario, u.nombre as nombre_operario,
                MAX(IF(TIMESTAMPDIFF(SECOND, ma.ultima_actividad, NOW()) <= 15, 1, 0)) as en_linea,
                MAX(fp_agg.marcas_asignadas) as marcas_asignadas,
                IFNULL(MAX(fp_agg.total_marcas), 0) as total_marcas,
                IFNULL(MAX(pk_op.total_asignados), 0) as total_asignados,
                IFNULL(MAX(pk_op.items_completados), 0) as items_completados,
                IFNULL(MAX(pk_op.novedades), 0) as novedades,
                IFNULL(MAX(pk_op.minutos_totales), 0) as minutos_totales
            FROM usuarios u
            LEFT JOIN monitoreo_actividad ma ON u.id = ma.id_usuario
            LEFT JOIN (
                SELECT operador_asignado,
                       GROUP_CONCAT(DISTINCT TRIM(UPPER(marca)) ORDER BY TRIM(UPPER(marca)) SEPARATOR ', ') as marcas_asignadas,
                       COUNT(DISTINCT TRIM(UPPER(marca))) as total_marcas
                FROM fabricantes_proveedores
                WHERE id_empresa = %s AND TRIM(UPPER(marca)) != 'NO EN BASE DE DATOS'
                GROUP BY operador_asignado
            ) fp_agg ON u.id = fp_agg.operador_asignado
            LEFT JOIN (
                SELECT
                    CASE
                        WHEN p.id_auxiliar_asignado IS NOT NULL THEN p.id_auxiliar_asignado
                        ELSE fp_d.operador_asignado
                    END as op_efectivo,
                    COUNT(p.id) as total_asignados,
                    SUM(CASE WHEN p.estado_actividad IN ('ALISTADO', 'VERIFICADO', 'DESPACHADO', 'FINALIZADO', 'TERMINADO') THEN 1 ELSE 0 END) as items_completados,
                    SUM(CASE WHEN p.novedad_alistamiento IS NOT NULL THEN 1 ELSE 0 END) as novedades,
                    SUM(CASE WHEN p.fecha_inicio_alistamiento IS NOT NULL AND p.fecha_fin_alistamiento IS NOT NULL
                             THEN TIMESTAMPDIFF(MINUTE, p.fecha_inicio_alistamiento, p.fecha_fin_alistamiento) ELSE 0 END) as minutos_totales
                FROM picking_importacion_raw p
                LEFT JOIN (
                    SELECT id_empresa, TRIM(UPPER(marca)) as marca_norm, MAX(operador_asignado) as operador_asignado
                    FROM fabricantes_proveedores
                    WHERE id_empresa = %s AND TRIM(UPPER(marca)) != 'NO EN BASE DE DATOS'
                    GROUP BY id_empresa, TRIM(UPPER(marca))
                ) fp_d ON TRIM(UPPER(p.marca)) = fp_d.marca_norm AND p.id_empresa = fp_d.id_empresa
                WHERE p.id_empresa = %s
                  AND p.puerta_asignada IS NOT NULL
                  AND (p.estado_actividad IS NULL OR p.estado_actividad NOT IN ('TERMINADO', 'PROMO_HUERFANA'))
                  AND (p.id_auxiliar_asignado IS NOT NULL OR fp_d.operador_asignado IS NOT NULL)
                GROUP BY op_efectivo
            ) pk_op ON u.id = pk_op.op_efectivo
            WHERE u.empresa_id = %s AND u.perfil IN ('operador_bodegas', 'operador_logistica')
            GROUP BY u.id, u.nombre
            ORDER BY en_linea DESC, u.nombre ASC
        """, (empresa_id, empresa_id, empresa_id, empresa_id))

        for op in cur.fetchall():
            asignados = int(op['total_asignados'] or 0)
            completados = int(op['items_completados'] or 0)
            novedades = int(op['novedades'] or 0)
            mins = float(op['minutos_totales'] or 0)

            op_dict = {
                'id_operario': int(op['id_operario']),
                'nombre_operario': str(op['nombre_operario']),
                'en_linea': int(op.get('en_linea', 0)),
                'marcas_asignadas': str(op['marcas_asignadas']) if op['marcas_asignadas'] else None,
                'total_marcas': int(op['total_marcas'] or 0),
                'items_completados': completados,
                'avance_porcentaje': round((completados / asignados) * 100) if asignados > 0 else 0,
                'velocidad': round(completados / mins, 2) if mins > 0 else 0.0,
                'indice_novedades': round((novedades / completados) * 100, 1) if completados > 0 else 0.0
            }
            operarios_marcas.append(op_dict)

        cur.execute("""
            SELECT
                u.id as id_verificador, u.nombre as nombre_verificador,
                IF(TIMESTAMPDIFF(SECOND, ma.ultima_actividad, NOW()) <= 15, 1, 0) as en_linea,
                COUNT(p.id) as total_verificados,
                SUM(CASE WHEN p.cajas_alistadas != p.cajas_verificadas OR p.unidades_alistadas != p.unidades_verificadas THEN 1 ELSE 0 END) as discrepancias
            FROM usuarios u
            LEFT JOIN monitoreo_actividad ma ON u.id = ma.id_usuario
            LEFT JOIN picking_importacion_raw p ON p.id_verificador = u.id AND p.id_empresa = %s AND p.fecha_verificacion >= DATE_SUB(NOW(), INTERVAL 14 HOUR)
            WHERE u.empresa_id = %s AND u.perfil IN ('verificador', 'verificador_bodegas', 'supervisor', 'controlador_bodegas', 'controlador_logistica')
            GROUP BY u.id, u.nombre, ma.ultima_actividad
            ORDER BY en_linea DESC, total_verificados DESC
        """, (empresa_id, empresa_id))

        for v in cur.fetchall():
            verificados = int(v['total_verificados'] or 0)
            discrepancias = int(v['discrepancias'] or 0)

            cur.execute("""
                SELECT COUNT(p2.id) as total_items_ordenes_tocadas
                FROM picking_importacion_raw p2
                WHERE p2.id_empresa = %s
                  AND p2.numero_orden_origen IN (
                      SELECT DISTINCT numero_orden_origen
                      FROM picking_importacion_raw
                      WHERE id_verificador = %s
                        AND id_empresa = %s
                        AND fecha_verificacion >= DATE_SUB(NOW(), INTERVAL 14 HOUR)
                  )
            """, (empresa_id, v['id_verificador'], empresa_id))
            row_total = cur.fetchone()
            total_items_ordenes = int(row_total['total_items_ordenes_tocadas']) if row_total else 0

            v_dict = {
                'id_verificador': int(v['id_verificador']),
                'nombre_verificador': str(v['nombre_verificador']),
                'en_linea': int(v.get('en_linea', 0)),
                'items_verificados': verificados,
                'discrepancias': discrepancias,
                'indice_discrepancia': round((discrepancias / verificados) * 100, 1) if verificados > 0 else 0.0,
                'avance_porcentaje': round((verificados / total_items_ordenes) * 100) if total_items_ordenes > 0 else 0
            }
            verificadores_kpis.append(v_dict)

        cur.execute("""
            SELECT COUNT(id) as total_backlog
            FROM picking_importacion_raw
            WHERE id_empresa = %s AND puerta_asignada IS NOT NULL AND estado_actividad = 'ALISTADO'
        """, (empresa_id,))
        row_backlog = cur.fetchone()
        if row_backlog:
            kpis['backlog_verificacion'] = int(row_backlog['total_backlog'])

        cur.execute("""
            SELECT TRIM(UPPER(p.marca)) as marca, COUNT(*) as total_items
            FROM picking_importacion_raw p
            LEFT JOIN (
                SELECT id_empresa, TRIM(UPPER(marca)) as marca_norm, MAX(operador_asignado) as operador_asignado
                FROM fabricantes_proveedores
                WHERE id_empresa = %s AND TRIM(UPPER(marca)) != 'NO EN BASE DE DATOS'
                GROUP BY id_empresa, TRIM(UPPER(marca))
            ) fp ON TRIM(UPPER(p.marca)) = fp.marca_norm AND p.id_empresa = fp.id_empresa
            WHERE p.id_empresa = %s
              AND TRIM(UPPER(p.marca)) != 'NO EN BASE DE DATOS'
              AND p.id_auxiliar_asignado IS NULL
              AND fp.operador_asignado IS NULL
              AND (p.estado_actividad IS NULL OR p.estado_actividad IN ('PENDIENTE', 'ASIGNADO', 'EN_PROCESO'))
              AND p.autorizacion_alistamiento = TRUE
            GROUP BY TRIM(UPPER(p.marca))
            ORDER BY total_items DESC
        """, (empresa_id, empresa_id))

        for mh in cur.fetchall():
            marcas_huerfanas.append({
                'marca': str(mh['marca']),
                'total_items': int(mh['total_items'])
            })

        cur.execute("""
            SELECT
                numero_orden_origen as orden, MAX(puerta_asignada) as puerta_asignada,
                MAX(secuencia_alistamiento) as secuencia, COUNT(*) as total_items,
                SUM(CASE WHEN estado_actividad IN ('ALISTADO', 'VERIFICADO', 'DESPACHADO', 'TERMINADO') THEN 1 ELSE 0 END) as items_listos,
                SUM(CASE WHEN estado_actividad IN ('VERIFICADO', 'DESPACHADO', 'TERMINADO') THEN 1 ELSE 0 END) as items_verificados,
                SUM(CASE WHEN estado_actividad IN ('DESPACHADO', 'TERMINADO') THEN 1 ELSE 0 END) as items_despachados,
                MIN(fecha_inicio_alistamiento) as inicio, MAX(fecha_fin_alistamiento) as fin,
                SUM(CASE WHEN fecha_inicio_alistamiento IS NOT NULL AND fecha_fin_alistamiento IS NOT NULL THEN TIMESTAMPDIFF(MINUTE, fecha_inicio_alistamiento, fecha_fin_alistamiento) ELSE 0 END) as minutos_totales
            FROM picking_importacion_raw
            WHERE id_empresa = %s AND puerta_asignada IS NOT NULL AND (estado_actividad IS NULL OR estado_actividad != 'PROMO_HUERFANA')
            GROUP BY numero_orden_origen
            HAVING SUM(CASE WHEN estado_actividad IN ('PENDIENTE', 'ASIGNADO', 'EN_PROCESO', 'ALISTADO', 'VERIFICADO', 'DESPACHADO', 'TERMINADO') THEN 1 ELSE 0 END) > 0
        """, (empresa_id,))

        activos = []
        finalizados = []
        ahora = datetime.now()
        total_items_speed = 0
        total_mins_speed = 0

        for o in cur.fetchall():
            total_it = int(o['total_items'] or 0)
            it_listos = int(o['items_listos'] or 0)
            it_verif = int(o['items_verificados'] or 0)
            it_desp = int(o['items_despachados'] or 0)
            mins = float(o['minutos_totales'] or 0)

            es_alistado = (it_listos == total_it) and (total_it > 0)
            es_verificado = (it_verif == total_it) and (total_it > 0)
            es_despachado = (it_desp == total_it) and (total_it > 0)

            velocidad = 0.0
            if mins > 0:
                velocidad = round(float(it_listos) / mins, 2)
                total_items_speed += float(it_listos)
                total_mins_speed += mins
            elif float(it_listos) > 0 and o['inicio']:
                try:
                    inicio_dt = o['inicio'] if isinstance(o['inicio'], datetime) else datetime.strptime(str(o['inicio']), '%Y-%m-%d %H:%M:%S')
                    elapsed = (ahora - inicio_dt).total_seconds() / 60.0
                    if elapsed > 0:
                        velocidad = round(float(it_listos) / elapsed, 2)
                        total_items_speed += float(it_listos)
                        total_mins_speed += elapsed
                except Exception:
                    pass

            duracion_str = "--:--"
            if es_alistado and o['inicio'] and o['fin']:
                try:
                    inicio_dt = o['inicio'] if isinstance(o['inicio'], datetime) else datetime.strptime(str(o['inicio']), '%Y-%m-%d %H:%M:%S')
                    fin_dt = o['fin'] if isinstance(o['fin'], datetime) else datetime.strptime(str(o['fin']), '%Y-%m-%d %H:%M:%S')
                    diff = fin_dt - inicio_dt
                    horas = int(diff.total_seconds()) // 3600
                    minutos = (int(diff.total_seconds()) % 3600) // 60
                    segundos = int(diff.total_seconds()) % 60
                    duracion_str = f"{horas:02}:{minutos:02}:{segundos:02}"
                except Exception:
                    pass

            estado_visual = 'EN_PROCESO'
            is_finalizado = False

            if es_despachado:
                estado_visual = 'DESPACHADO'
                is_finalizado = True
            elif es_verificado:
                estado_visual = 'VERIFICADO'
                is_finalizado = True
            elif es_alistado:
                estado_visual = 'ALISTADO'

            segundos_transcurridos = None
            if o['inicio'] and estado_visual not in ['TERMINADO', 'DESPACHADO', 'VERIFICADO', 'ALISTADO']:
                try:
                    inicio_dt = o['inicio'] if isinstance(o['inicio'], datetime) else datetime.strptime(str(o['inicio']), '%Y-%m-%d %H:%M:%S')
                    segundos_transcurridos = int((ahora - inicio_dt).total_seconds())
                except Exception:
                    segundos_transcurridos = 0

            inicio_str = o['inicio'].strftime('%Y-%m-%d %H:%M:%S') if isinstance(o['inicio'], datetime) else str(o['inicio'] or '')
            fin_str = o['fin'].strftime('%Y-%m-%d %H:%M:%S') if isinstance(o['fin'], datetime) else str(o['fin'] or '')

            o_clean = {
                'orden': str(o['orden']),
                'puerta_asignada': str(o['puerta_asignada']) if o['puerta_asignada'] else '',
                'total_items': total_it,
                'items_listos': it_listos,
                'velocidad': velocidad,
                'duracion_str': duracion_str,
                'estado_visual': estado_visual,
                'segundos_transcurridos': segundos_transcurridos,
                'secuencia': int(o['secuencia'] if o['secuencia'] is not None else 0),
                'inicio_str': inicio_str,
                'fin_str': fin_str
            }

            if is_finalizado:
                try:
                    fecha_cierre = o['fin'] if isinstance(o['fin'], datetime) else (datetime.strptime(str(o['fin']), '%Y-%m-%d %H:%M:%S') if o['fin'] else ahora)
                    if (ahora - fecha_cierre) < timedelta(hours=24):
                        finalizados.append(o_clean)
                except Exception:
                    finalizados.append(o_clean)
            else:
                activos.append(o_clean)

        kpis['pedidos_pendientes_reales'] = len(ordenes_sin_asignar) + len(activos)
        kpis['pedidos_totales'] = kpis['pedidos_pendientes_reales']
        if total_mins_speed > 0:
            kpis['velocidad_promedio'] = round(total_items_speed / total_mins_speed, 2)

        activos.sort(key=lambda x: (x['secuencia'], x['inicio_str']), reverse=False)
        finalizados.sort(key=lambda x: x['fin_str'], reverse=True)
        ordenes_procesadas = activos + finalizados

        resp = jsonify({
            'kpis': kpis,
            'ordenes_pendientes': ordenes_sin_asignar,
            'operarios_marcas': operarios_marcas,
            'verificadores_kpis': verificadores_kpis,
            'marcas_huerfanas': marcas_huerfanas,
            'ordenes_asignadas': ordenes_procesadas
        })
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception as e:
        import traceback
        traceback.print_exc()
        return jsonify({'error': str(e)}), 200
    finally:
        if cur:
            cur.close()


# ==============================================================================
# ALIAS Y EXCEPCIONES IA
# ==============================================================================
@bp_bodegas.route('/api/bodegas/alias/pendientes', methods=['GET'])
@login_required_custom
@controlador_bodegas_required
def alias_pendientes():
    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT MAX(id) as id, descripcion_producto as descripcion_origen, MAX(ean_leido) as ean_leido, COUNT(*) as cantidad_veces
            FROM picking_importacion_raw
            WHERE id_empresa = %s AND autorizacion_alistamiento = FALSE AND (estado_actividad = 'PENDIENTE' OR estado_actividad IS NULL)
            GROUP BY descripcion_producto
            ORDER BY cantidad_veces DESC
        """, (session.get('empresa_id'),))
        data = cur.fetchall()
        resp = jsonify(data)
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception:
        return jsonify([])
    finally:
        if cur:
            cur.close()


@bp_bodegas.route('/api/bodegas/alias/catalogo', methods=['GET'])
@login_required_custom
@controlador_bodegas_required
def alias_catalogo():
    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT ean, producto, fabricante
            FROM productos
            WHERE id_empresa = %s AND ean IS NOT NULL AND ean != ''
            ORDER BY producto ASC
        """, (session.get('empresa_id'),))
        data = cur.fetchall()
        resp = jsonify(data)
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception:
        return jsonify([])
    finally:
        if cur:
            cur.close()


@bp_bodegas.route('/api/bodegas/alias/guardar', methods=['POST'])
@login_required_custom
@controlador_bodegas_required
def alias_guardar():
    data = request.get_json(silent=True) or {}
    desc_origen = data.get('descripcion_origen')
    ean_correcto = data.get('ean_correcto')
    empresa_id = session.get('empresa_id')

    if not desc_origen or not ean_correcto:
        return jsonify({'status': 'error', 'message': 'Faltan datos'})

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

            cur.execute(
                "SELECT producto, fabricante FROM productos WHERE id_empresa = %s AND ean = %s FOR UPDATE",
                (empresa_id, ean_correcto)
            )
            prod_db = cur.fetchone()

            if not prod_db:
                mysql.connection.rollback()
                return jsonify({'status': 'error', 'message': 'Producto no encontrado en catálogo'})

            # Bloqueo Pesimista (FOR UPDATE) sobre los registros a actualizar
            cur.execute("""
                SELECT id FROM picking_importacion_raw
                WHERE id_empresa = %s AND descripcion_producto = %s AND autorizacion_alistamiento = FALSE
                FOR UPDATE
            """, (empresa_id, desc_origen))

            cur.execute("""
                UPDATE picking_importacion_raw
                SET codigo_producto = %s, descripcion_producto = %s, marca = %s, autorizacion_alistamiento = TRUE
                WHERE id_empresa = %s AND descripcion_producto = %s AND autorizacion_alistamiento = FALSE
            """, (ean_correcto, prod_db['producto'], prod_db['fabricante'], empresa_id, desc_origen))

            # Persistir aprendizaje en maestra_alias_empresas con aislamiento Multi-Tenant (Ley 1)
            cur.execute("""
                SELECT id FROM maestra_alias_empresas
                WHERE id_empresa = %s AND descripcion_origen = %s
                FOR UPDATE
            """, (empresa_id, desc_origen))
            row_alias = cur.fetchone()
            if row_alias:
                cur.execute("""
                    UPDATE maestra_alias_empresas
                    SET ean_correcto = %s
                    WHERE id = %s AND id_empresa = %s
                """, (ean_correcto, row_alias['id'], empresa_id))
            else:
                cur.execute("""
                    INSERT INTO maestra_alias_empresas (id_empresa, descripcion_origen, ean_correcto)
                    VALUES (%s, %s, %s)
                """, (empresa_id, desc_origen, ean_correcto))

            _registrar_auditoria_bodegas(cur, 'ALIAS_GUARDAR', data, empresa_id_override=empresa_id)
            mysql.connection.commit()
            return jsonify({'status': 'success', 'message': 'Alias guardado y pedidos liberados.'})

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'status': 'error', 'message': str(e)})
        finally:
            if cur:
                cur.close()

    return jsonify({'status': 'error', 'message': 'Conflicto de concurrencia.'})


@bp_bodegas.route('/api/bodegas/alias/permitir', methods=['POST'])
@login_required_custom
@controlador_bodegas_required
def alias_permitir():
    data = request.get_json(silent=True) or {}
    desc_origen = data.get('descripcion_origen')
    empresa_id = session.get('empresa_id')

    if not desc_origen:
        return jsonify({'status': 'error', 'message': 'Faltan datos'})

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor()
            cur.execute("""
                SELECT id FROM picking_importacion_raw
                WHERE id_empresa = %s AND descripcion_producto = %s AND autorizacion_alistamiento = FALSE
                FOR UPDATE
            """, (empresa_id, desc_origen))

            cur.execute("""
                UPDATE picking_importacion_raw
                SET autorizacion_alistamiento = TRUE,
                    novedad_alistamiento = CASE
                        WHEN codigo_producto IS NULL OR TRIM(codigo_producto) = '' OR TRIM(UPPER(codigo_producto)) = 'SIN_CODIGO'
                        THEN 'AUTORIZADO_CIEGAS'
                        ELSE novedad_alistamiento
                    END,
                    id_supervisor_novedad = CASE
                        WHEN codigo_producto IS NULL OR TRIM(codigo_producto) = '' OR TRIM(UPPER(codigo_producto)) = 'SIN_CODIGO'
                        THEN %s
                        ELSE id_supervisor_novedad
                    END
                WHERE id_empresa = %s AND descripcion_producto = %s AND autorizacion_alistamiento = FALSE
            """, (session.get('usuario_id'), empresa_id, desc_origen))

            _registrar_auditoria_bodegas(cur, 'ALIAS_PERMITIR_BYPASS', data, empresa_id_override=empresa_id)
            mysql.connection.commit()
            return jsonify({'status': 'success', 'message': 'Bypass exitoso. Item liberado.'})
        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'status': 'error', 'message': str(e)})
        finally:
            if cur:
                cur.close()

    return jsonify({'status': 'error', 'message': 'Conflicto de concurrencia.'})


@bp_bodegas.route('/api/bodegas/resolver_promo_huerfana', methods=['POST'])
@login_required_custom
@controlador_bodegas_required
def resolver_promo_huerfana():
    data = request.get_json(silent=True) or {}
    id_row = data.get('id_row')
    empresa_id = session.get('empresa_id')

    if not id_row:
        return jsonify({'status': 'error', 'message': 'ID de fila obligatorio.'})

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

            # Bloqueo Pesimista (FOR UPDATE) sobre el registro huérfano antes de explotarlo y eliminarlo
            cur.execute(
                "SELECT * FROM picking_importacion_raw WHERE id = %s AND id_empresa = %s AND estado_actividad = 'PROMO_HUERFANA' FOR UPDATE",
                (id_row, empresa_id)
            )
            orphan = cur.fetchone()
            if not orphan:
                mysql.connection.rollback()
                return jsonify({'status': 'error', 'message': 'No se encontró la promoción huérfana en la orden.'})

            ean_promo = orphan['codigo_producto']
            cur.execute(
                "SELECT * FROM promociones_clientes WHERE ean_promo = %s AND id_empresa = %s AND estado = 'ACTIVO'",
                (ean_promo, empresa_id)
            )
            componentes = cur.fetchall()

            if not componentes:
                cur.execute(
                    "SELECT * FROM promociones_clientes WHERE nombre_promo = %s AND id_empresa = %s AND estado = 'ACTIVO'",
                    (orphan['descripcion_producto'], empresa_id)
                )
                componentes = cur.fetchall()
                if componentes:
                    ean_promo = componentes[0]['ean_promo']

            if not componentes:
                mysql.connection.rollback()
                return jsonify({
                    'status': 'error',
                    'message': 'El combo aún no existe en el módulo de Promociones. Configúralo primero y luego presiona este botón.'
                })

            nombre_promo = componentes[0]['nombre_promo']

            cur.execute(
                "SELECT factor_conversion FROM productos WHERE (ean = %s OR sku = %s) AND id_empresa = %s",
                (ean_promo, ean_promo, empresa_id)
            )
            prod_info = cur.fetchone()
            factor = prod_info['factor_conversion'] if prod_info and prod_info['factor_conversion'] else 1

            total_promos_pedidas = (orphan['cajas_calculadas'] * factor) + orphan['unidades_calculadas']

            puerta_heredada = orphan.get('puerta_asignada')
            estado_hijo = 'ASIGNADO' if puerta_heredada else 'PENDIENTE'
            sec_heredada = orphan.get('secuencia_alistamiento') or 0
            f_ini_heredada = (orphan.get('fecha_inicio_alistamiento') or datetime.now()) if puerta_heredada else None
            id_aux_heredado = orphan.get('id_auxiliar_asignado') if puerta_heredada else None
            nom_aux_heredado = orphan.get('nombre_auxiliar_asignado') if puerta_heredada else None

            data_to_insert = []
            for comp in componentes:
                hijo_code = comp['ean_componente']
                hijo_cajas_total = total_promos_pedidas * comp['cajas_componente']
                hijo_unid_total = total_promos_pedidas * comp['fracciones_componente']

                cur.execute(
                    "SELECT producto, fabricante FROM productos WHERE (ean = %s OR sku = %s) AND id_empresa = %s",
                    (hijo_code, hijo_code, empresa_id)
                )
                hijo_info = cur.fetchone()
                hijo_desc = hijo_info['producto'] if hijo_info else f"ITEM SIN NOMBRE ({hijo_code})"
                hijo_marca = hijo_info['fabricante'] if hijo_info else 'GENERICO'

                hijo_desc_visual = f"{hijo_desc} (Kit: {nombre_promo})"

                if hijo_cajas_total > 0 or hijo_unid_total > 0:
                    data_to_insert.append((
                        empresa_id, orphan['numero_orden_origen'], orphan['zona'], hijo_code, orphan['ean_leido'],
                        hijo_desc_visual, hijo_marca, hijo_cajas_total, 0, hijo_unid_total, 0, estado_hijo,
                        orphan['fecha_creacion_orden'], orphan['fecha_entrega_orden'], True,
                        puerta_heredada, sec_heredada, f_ini_heredada, id_aux_heredado, nom_aux_heredado
                    ))

            if data_to_insert:
                query = """
                    INSERT INTO picking_importacion_raw
                    (id_empresa, numero_orden_origen, zona, codigo_producto, ean_leido, descripcion_producto, marca,
                     cajas_calculadas, cajas_alistadas, unidades_calculadas, unidades_alistadas, estado_actividad,
                     fecha_creacion_orden, fecha_entrega_orden, autorizacion_alistamiento,
                     puerta_asignada, secuencia_alistamiento, fecha_inicio_alistamiento, id_auxiliar_asignado, nombre_auxiliar_asignado)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """
                cur.executemany(query, data_to_insert)

            cur.execute("DELETE FROM picking_importacion_raw WHERE id = %s AND id_empresa = %s", (id_row, empresa_id))

            _registrar_auditoria_bodegas(cur, 'RESOLVER_PROMO_HUERFANA', data, empresa_id_override=empresa_id)
            mysql.connection.commit()
            return jsonify({'status': 'success', 'message': 'Promoción resuelta. Los componentes han sido liberados a la bodega.'})

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'status': 'error', 'message': str(e)})
        finally:
            if cur:
                cur.close()

    return jsonify({'status': 'error', 'message': 'Conflicto de concurrencia.'})


# ==============================================================================
# REPORTES Y EXPORTACIONES
# ==============================================================================
@bp_bodegas.route('/api/bodegas/reportes/novedades')
@login_required_custom
@controlador_bodegas_required
def reporte_novedades():
    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT
                p.numero_orden_origen as orden, p.codigo_producto, p.descripcion_producto,
                p.novedad_alistamiento, p.nombre_auxiliar_asignado as operario,
                IFNULL(s.nombre, 'Sin Auth') as supervisor, p.fecha_fin_alistamiento as fecha
            FROM picking_importacion_raw p
            LEFT JOIN usuarios s ON p.id_supervisor_novedad = s.id AND p.id_empresa = s.empresa_id
            WHERE p.id_empresa = %s AND p.novedad_alistamiento IS NOT NULL
            ORDER BY p.fecha_fin_alistamiento DESC LIMIT 100
        """, (session.get('empresa_id'),))
        data = cur.fetchall()
        resp = jsonify(data)
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception:
        return jsonify([])
    finally:
        if cur:
            cur.close()


@bp_bodegas.route('/api/bodegas/historial_actas')
@login_required_custom
@controlador_bodegas_required
def historial_actas():
    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT
                a.numero_orden,
                a.placa_vehiculo,
                IFNULL(u.nombre, 'Sin Auth') as supervisor,
                a.fecha_generacion
            FROM actas_despacho_flotacarga a
            LEFT JOIN usuarios u ON a.id_supervisor_despacho = u.id AND a.id_empresa = u.empresa_id
            WHERE a.id_empresa = %s
            ORDER BY a.fecha_generacion DESC LIMIT 100
        """, (session.get('empresa_id'),))
        data = cur.fetchall()

        for row in data:
            if isinstance(row['fecha_generacion'], datetime):
                row['fecha_generacion'] = row['fecha_generacion'].strftime('%Y-%m-%d %H:%M:%S')

        resp = jsonify(data)
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception as e:
        print(f"Error historial actas: {e}")
        return jsonify([])
    finally:
        if cur:
            cur.close()
# ==============================================================================
# ASIGNACIÓN DE MARCAS, PUERTAS E ÍTEMS DE ORDEN (MULTI-TENANT ESTRICTO)
# ==============================================================================
@bp_bodegas.route('/api/bodegas/operarios_asignacion', methods=['GET'])
@login_required_custom
@controlador_bodegas_required
def operarios_asignacion():
    empresa_id = session.get('empresa_id')
    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

        cur.execute(
            "SELECT id, nombre FROM usuarios WHERE empresa_id = %s AND perfil IN ('operador_bodegas', 'operador_logistica') ORDER BY nombre ASC",
            (empresa_id,)
        )
        operarios = cur.fetchall()

        cur.execute("""
            SELECT m.marca, m.nombre_marca, fp.operador_asignado
            FROM (
                SELECT TRIM(UPPER(fabricante)) as marca, TRIM(UPPER(fabricante)) as nombre_marca
                FROM productos
                WHERE id_empresa = %s AND fabricante IS NOT NULL AND TRIM(fabricante) != '' AND TRIM(UPPER(fabricante)) != 'NO EN BASE DE DATOS'
                UNION
                SELECT TRIM(UPPER(marca)) as marca, TRIM(UPPER(marca)) as nombre_marca
                FROM picking_importacion_raw
                WHERE id_empresa = %s AND marca IS NOT NULL AND TRIM(marca) != '' AND TRIM(UPPER(marca)) != 'NO EN BASE DE DATOS'
            ) m
            LEFT JOIN (
                SELECT id_empresa, TRIM(UPPER(marca)) as marca_norm, MAX(operador_asignado) as operador_asignado
                FROM fabricantes_proveedores
                WHERE id_empresa = %s AND TRIM(UPPER(marca)) != 'NO EN BASE DE DATOS'
                GROUP BY id_empresa, TRIM(UPPER(marca))
            ) fp ON m.marca = fp.marca_norm AND fp.id_empresa = %s
            ORDER BY m.nombre_marca ASC
        """, (empresa_id, empresa_id, empresa_id, empresa_id))
        marcas = cur.fetchall()

        resp = jsonify({'operarios': operarios, 'marcas': marcas})
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception:
        return jsonify({'operarios': [], 'marcas': []})
    finally:
        if cur:
            cur.close()


@bp_bodegas.route('/api/bodegas/guardar_asignacion_marcas', methods=['POST'])
@login_required_custom
@controlador_bodegas_required
def guardar_asignacion_marcas():
    d = request.get_json(silent=True) or {}
    empresa_id = session.get('empresa_id')
    id_operario = d.get('id_operario')
    marcas = d.get('marcas', [])

    if not id_operario:
        return jsonify({'status': 'error', 'message': 'Faltan datos.'})

    marcas_limpias = []
    vistos = set()
    for m in marcas:
        m_norm = str(m or '').strip().upper()
        if m_norm and m_norm != 'NO EN BASE DE DATOS' and m_norm not in vistos:
            vistos.add(m_norm)
            marcas_limpias.append(m_norm)

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor()

            # Validar pertenencia multi-tenant del operario y bloquear filas de asignación (Leyes 1 y 5)
            cur.execute(
                "SELECT id FROM usuarios WHERE id = %s AND empresa_id = %s FOR UPDATE",
                (id_operario, empresa_id)
            )
            if not cur.fetchone():
                mysql.connection.rollback()
                return jsonify({'status': 'error', 'message': 'El operario no pertenece a su empresa.'}), 403

            cur.execute(
                "SELECT id FROM fabricantes_proveedores WHERE id_empresa = %s AND (operador_asignado = %s OR TRIM(UPPER(marca)) = 'NO EN BASE DE DATOS') FOR UPDATE",
                (empresa_id, id_operario)
            )
            cur.execute(
                "DELETE FROM fabricantes_proveedores WHERE id_empresa = %s AND (operador_asignado = %s OR TRIM(UPPER(marca)) = 'NO EN BASE DE DATOS')",
                (empresa_id, id_operario)
            )

            if marcas_limpias:
                placeholders = ','.join(['%s'] * len(marcas_limpias))
                cur.execute(
                    f"SELECT id FROM fabricantes_proveedores WHERE id_empresa = %s AND TRIM(UPPER(marca)) IN ({placeholders}) FOR UPDATE",
                    [empresa_id] + marcas_limpias
                )
                cur.execute(
                    f"DELETE FROM fabricantes_proveedores WHERE id_empresa = %s AND TRIM(UPPER(marca)) IN ({placeholders})",
                    [empresa_id] + marcas_limpias
                )

                data_to_insert = [(empresa_id, m_norm, id_operario) for m_norm in marcas_limpias]
                cur.executemany("""
                    INSERT INTO fabricantes_proveedores (id_empresa, marca, operador_asignado)
                    VALUES (%s, %s, %s)
                    ON DUPLICATE KEY UPDATE operador_asignado = VALUES(operador_asignado)
                """, data_to_insert)

            _registrar_auditoria_bodegas(cur, 'GUARDAR_ASIGNACION_MARCAS', d, empresa_id_override=empresa_id)
            mysql.connection.commit()
            return jsonify({'status': 'success', 'message': 'Asignación guardada correctamente.'})

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'status': 'error', 'message': str(e)})
        finally:
            if cur:
                cur.close()

    return jsonify({'status': 'error', 'message': 'Conflicto de concurrencia.'})


@bp_bodegas.route('/bodegas/asignar_puerta', methods=['POST'])
@login_required_custom
@controlador_bodegas_required
def asignar_puerta():
    d = request.get_json(silent=True) or {}
    empresa_id = session.get('empresa_id')
    orden = d.get('numero_orden')
    puerta = d.get('puerta')
    secuencia = d.get('secuencia', 0)
    zona = d.get('zona', 'GENERAL')
    id_operario_integral = d.get('id_operario_integral')

    if not orden or not puerta:
        return jsonify({'error': 'Número de orden y puerta son obligatorios.'}), 400

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            aviso_marcas = ''

            # Bloqueo pesimista sobre todos los ítems de la orden en el inquilino (Ley 5)
            cur.execute("""
                SELECT id FROM picking_importacion_raw
                WHERE numero_orden_origen = %s AND id_empresa = %s
                FOR UPDATE
            """, (orden, empresa_id))

            if id_operario_integral:
                cur.execute(
                    "SELECT nombre FROM usuarios WHERE id = %s AND empresa_id = %s FOR UPDATE",
                    (id_operario_integral, empresa_id)
                )
                op_data = cur.fetchone()
                if not op_data:
                    mysql.connection.rollback()
                    return jsonify({'error': 'Operador no encontrado.'}), 404

                nombre_operario = op_data['nombre']

                cur.execute("""
                    UPDATE picking_importacion_raw
                    SET puerta_asignada = %s,
                        secuencia_alistamiento = %s,
                        zona = %s,
                        estado_actividad = CASE WHEN estado_actividad = 'PROMO_HUERFANA' THEN 'PROMO_HUERFANA' ELSE 'ASIGNADO' END,
                        fecha_inicio_alistamiento = NOW(),
                        id_auxiliar_asignado = %s,
                        nombre_auxiliar_asignado = %s
                    WHERE numero_orden_origen = %s AND id_empresa = %s
                      AND (estado_actividad = 'PENDIENTE' OR estado_actividad IS NULL OR estado_actividad = 'PROMO_HUERFANA')
                """, (puerta, secuencia, zona, id_operario_integral, nombre_operario, orden, empresa_id))

            else:
                # 1. Operadores con marcas comerciales activas dentro de la orden
                cur.execute("""
                    SELECT DISTINCT u.id, u.nombre
                    FROM picking_importacion_raw p
                    INNER JOIN (
                        SELECT id_empresa, TRIM(UPPER(marca)) as marca_norm, MAX(operador_asignado) as operador_asignado
                        FROM fabricantes_proveedores
                        WHERE id_empresa = %s AND TRIM(UPPER(marca)) != 'NO EN BASE DE DATOS'
                        GROUP BY id_empresa, TRIM(UPPER(marca))
                    ) fp ON TRIM(UPPER(p.marca)) = fp.marca_norm AND p.id_empresa = fp.id_empresa
                    INNER JOIN usuarios u ON fp.operador_asignado = u.id AND u.empresa_id = fp.id_empresa
                    WHERE p.numero_orden_origen = %s
                      AND p.id_empresa = %s
                      AND TRIM(UPPER(IFNULL(p.marca, ''))) NOT IN ('', 'NO EN BASE DE DATOS')
                      AND (p.estado_actividad IS NULL OR p.estado_actividad != 'PROMO_HUERFANA')
                    ORDER BY u.id ASC
                """, (empresa_id, orden, empresa_id))
                operarios = cur.fetchall()

                # 2. Si ninguna marca coincide en la orden, priorizar operadores conectados en línea
                if not operarios:
                    cur.execute("""
                        SELECT u.id, u.nombre
                        FROM usuarios u
                        INNER JOIN monitoreo_actividad ma ON u.id = ma.id_usuario
                        WHERE u.empresa_id = %s
                          AND u.perfil IN ('operador_bodegas', 'operador_logistica')
                          AND TIMESTAMPDIFF(SECOND, ma.ultima_actividad, NOW()) <= 60
                        ORDER BY u.id ASC
                    """, (empresa_id,))
                    operarios = cur.fetchall()

                # 3. Respaldo final si aún no hay operadores en línea al momento de abrir muelle
                if not operarios:
                    cur.execute(
                        "SELECT id, nombre FROM usuarios WHERE empresa_id = %s AND perfil IN ('operador_bodegas', 'operador_logistica') ORDER BY id ASC",
                        (empresa_id,)
                    )
                    operarios = cur.fetchall()

                # Garantizar id_auxiliar_asignado = NULL en marcas comerciales reales (modalidad estricta por marcas)
                cur.execute("""
                    UPDATE picking_importacion_raw
                    SET puerta_asignada = %s,
                        secuencia_alistamiento = %s,
                        zona = %s,
                        estado_actividad = CASE WHEN estado_actividad = 'PROMO_HUERFANA' THEN 'PROMO_HUERFANA' ELSE 'ASIGNADO' END,
                        fecha_inicio_alistamiento = NOW(),
                        id_auxiliar_asignado = NULL,
                        nombre_auxiliar_asignado = NULL
                    WHERE numero_orden_origen = %s AND id_empresa = %s
                      AND (estado_actividad = 'PENDIENTE' OR estado_actividad IS NULL OR estado_actividad = 'PROMO_HUERFANA')
                """, (puerta, secuencia, zona, orden, empresa_id))

                # Reparto equitativo EXCLUSIVO para productos Caso 2 (NO EN BASE DE DATOS / SIN CÓDIGO sin marca catalogada)
                cur.execute("""
                    SELECT id FROM picking_importacion_raw
                    WHERE numero_orden_origen = %s AND id_empresa = %s
                      AND TRIM(UPPER(IFNULL(marca, ''))) IN ('', 'NO EN BASE DE DATOS')
                      AND (estado_actividad IS NULL OR estado_actividad != 'PROMO_HUERFANA')
                    ORDER BY id ASC
                    FOR UPDATE
                """, (orden, empresa_id))
                items_no_bd = cur.fetchall()

                if operarios and items_no_bd:
                    for i, item in enumerate(items_no_bd):
                        op_asignado = operarios[i % len(operarios)]
                        cur.execute("""
                            UPDATE picking_importacion_raw
                            SET id_auxiliar_asignado = %s,
                                nombre_auxiliar_asignado = %s,
                                marca = 'NO EN BASE DE DATOS'
                            WHERE id = %s AND id_empresa = %s
                        """, (op_asignado['id'], op_asignado['nombre'], item['id'], empresa_id))

                # Detectar marcas comerciales reales sin operador asignado para advertir al Controlador sin repartirlas al azar
                cur.execute("""
                    SELECT DISTINCT TRIM(UPPER(p.marca)) AS marca_sin_op
                    FROM picking_importacion_raw p
                    LEFT JOIN (
                        SELECT id_empresa, TRIM(UPPER(marca)) as marca_norm, MAX(operador_asignado) as operador_asignado
                        FROM fabricantes_proveedores
                        WHERE id_empresa = %s AND TRIM(UPPER(marca)) != 'NO EN BASE DE DATOS'
                        GROUP BY id_empresa, TRIM(UPPER(marca))
                    ) fp ON TRIM(UPPER(p.marca)) = fp.marca_norm AND p.id_empresa = fp.id_empresa
                    WHERE p.numero_orden_origen = %s
                      AND p.id_empresa = %s
                      AND TRIM(UPPER(IFNULL(p.marca, ''))) NOT IN ('', 'NO EN BASE DE DATOS')
                      AND (p.estado_actividad IS NULL OR p.estado_actividad != 'PROMO_HUERFANA')
                      AND fp.operador_asignado IS NULL
                """, (empresa_id, orden, empresa_id))
                marcas_sin_op = [r['marca_sin_op'] for r in (cur.fetchall() or []) if r.get('marca_sin_op')]
                if marcas_sin_op:
                    aviso_marcas = f" (Atención: {len(marcas_sin_op)} marca(s) comercial(es) sin operador asignado: {', '.join(marcas_sin_op)})"

            accion_aud = 'ASIGNAR_PUERTA_Y_OPERADOR_INTEGRAL' if id_operario_integral else 'ASIGNAR_PUERTA'
            _registrar_auditoria_bodegas(cur, accion_aud, d, empresa_id_override=empresa_id)
            mysql.connection.commit()

            msg_exito = (
                f'Muelle asignado con éxito a la Orden #{orden} (Asignación Integral)'
                if id_operario_integral
                else f'Muelle asignado con éxito a la Orden #{orden}{aviso_marcas}'
            )
            return jsonify({'message': msg_exito})

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'error': str(e)}), 500
        finally:
            if cur:
                cur.close()

    return jsonify({'error': 'Conflicto de concurrencia al asignar muelle.'}), 500


@bp_bodegas.route('/bodegas/api/items_orden/<orden>')
@login_required_custom
@controlador_bodegas_required
def get_items_orden(orden):
    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT
                p.id, p.codigo_producto, p.descripcion_producto, p.marca,
                p.cajas_calculadas, p.cajas_alistadas, p.cajas_verificadas,
                p.unidades_calculadas, p.unidades_alistadas, p.unidades_verificadas,
                p.estado_actividad, p.autorizacion_alistamiento,
                IFNULL(prod.unidad_embalaje, 'UND') as embalaje
            FROM picking_importacion_raw p
            LEFT JOIN productos prod
                ON (p.codigo_producto = prod.ean OR p.codigo_producto = prod.sku)
                AND p.id_empresa = prod.id_empresa
            WHERE p.numero_orden_origen = %s AND p.id_empresa = %s
        """, (orden, session.get('empresa_id')))
        items = cur.fetchall()
        resp = jsonify(items)
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception:
        return jsonify([])
    finally:
        if cur:
            cur.close()


@bp_bodegas.route('/bodegas/api/get_empleados')
@login_required_custom
@controlador_bodegas_required
def get_empleados():
    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT id, nombre
            FROM usuarios
            WHERE empresa_id = %s AND perfil IN ('operador_bodegas', 'operador_logistica')
        """, (session.get('empresa_id'),))
        resp = jsonify(cur.fetchall())
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception:
        return jsonify([])
    finally:
        if cur:
            cur.close()


@bp_bodegas.route('/api/bodegas/stats')
@login_required_custom
@controlador_bodegas_required
def bodegas_stats():
    empresa_id = session.get('empresa_id')
    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor()
        cur.execute("""
            SELECT
                COUNT(DISTINCT numero_orden_origen),
                SUM(CASE WHEN estado_actividad = 'PENDIENTE' OR estado_actividad IS NULL THEN 1 ELSE 0 END),
                SUM(CASE WHEN estado_actividad IN ('VERIFICADO', 'DESPACHADO') THEN 1 ELSE 0 END)
            FROM picking_importacion_raw
            WHERE id_empresa = %s AND (estado_actividad != 'TERMINADO' OR estado_actividad IS NULL)
        """, (empresa_id,))
        row = cur.fetchone()
        resp = jsonify({
            'ordenes_activas': row[0] or 0,
            'items_pendientes': int(row[1] or 0),
            'items_finalizados': int(row[2] or 0)
        })
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    finally:
        if cur:
            cur.close()


# ==============================================================================
# GESTIÓN DE PRODUCTOS NUEVOS Y CONFIGURACIONES VARIAS
# ==============================================================================
@bp_bodegas.route('/api/bodegas/productos/crear', methods=['POST'])
@login_required_custom
@controlador_bodegas_required
def crear_producto_manual():
    data = request.get_json(silent=True) or {}
    nit_empresa = str(session.get('empresa_id') or '').strip()
    nombre_empresa = str(session.get('nombre_empresa', session.get('empresa', 'Empresa'))).strip()

    embalaje = str(data.get('unidad_embalaje', 'UND')).strip().upper()
    if embalaje not in ['CAJA', 'DISPLAY']:
        embalaje = 'UND'

    ean = str(data.get('ean') or '').strip()
    if not ean or not data.get('producto'):
        return jsonify({'status': 'error', 'message': 'EAN y nombre del producto son obligatorios.'})

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor()
            cur.execute("SELECT tipo_empresa, nombre_comercial FROM empresas WHERE nit = %s LIMIT 1", (nit_empresa,))
            res = cur.fetchone()
            tipo_empresa = res[0] if res and res[0] else 'general'
            if res and res[1]:
                nombre_empresa = res[1]

            cur.execute(
                "SELECT id FROM productos WHERE ean = %s AND id_empresa = %s FOR UPDATE",
                (ean, nit_empresa)
            )
            cur.execute("""
                INSERT INTO productos (id_empresa, empresa, tipo_empresa, sku, ean, producto, fabricante, unidad_embalaje)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON DUPLICATE KEY UPDATE
                producto = VALUES(producto),
                fabricante = VALUES(fabricante),
                unidad_embalaje = VALUES(unidad_embalaje)
            """, (
                nit_empresa,
                nombre_empresa,
                tipo_empresa,
                ean,
                ean,
                data.get('producto'),
                data.get('fabricante'),
                embalaje
            ))

            _registrar_auditoria_bodegas(
                cur,
                'CREAR_PRODUCTO_MANUAL',
                data,
                empresa_id_override=nit_empresa,
                empresa_nombre_override=nombre_empresa
            )
            mysql.connection.commit()
            return jsonify({'status': 'success'})
        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'status': 'error', 'message': str(e)})
        finally:
            if cur:
                cur.close()

    return jsonify({'status': 'error', 'message': 'Conflicto de concurrencia.'})


@bp_bodegas.route('/bodegas/descargar_plantilla')
@login_required_custom
@controlador_bodegas_required
def descargar_plantilla_productos():
    nit_sesion = str(session.get('empresa_id', ''))

    cur = None
    try:
        cur = mysql.connection.cursor()
        cur.execute("SELECT nombre_comercial, tipo_empresa FROM empresas WHERE nit = %s LIMIT 1", (nit_sesion,))
        emp_data = cur.fetchone()

        if emp_data:
            nombre_real = emp_data[0]
            tipo_real = emp_data[1] or 'general'
        else:
            nombre_real = session.get('empresa', 'Empresa')
            tipo_real = session.get('tipo_empresa', 'general') or 'general'
    except Exception:
        nombre_real = session.get('empresa', 'Empresa')
        tipo_real = 'general'
    finally:
        if cur:
            cur.close()

    df_plantilla = pd.DataFrame([{
        'ID_EMPRESA': nit_sesion,
        'EMPRESA': nombre_real,
        'TIPO_EMPRESA': tipo_real,
        'FABRICANTE': 'MARCA',
        'PRODUCTO': 'DESCRIPCIÓN',
        'EAN': '0000000000000',
        'UNIDAD_EMBALAJE': 'UND',
        'FACTOR_CONVERSION': 1
    }])

    output = io.BytesIO()
    with pd.ExcelWriter(output, engine='xlsxwriter') as writer:
        df_plantilla.to_excel(writer, index=False, sheet_name='Plantilla')
    output.seek(0)

    return send_file(
        output,
        mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
        as_attachment=True,
        download_name='Plantilla_Productos.xlsx'
    )


@bp_bodegas.route('/bodegas/upload_productos_masivo', methods=['POST'])
@login_required_custom
@controlador_bodegas_required
def upload_productos_masivo():
    file = request.files.get('file')
    if not file:
        return jsonify({'error': 'No hay archivo'}), 400

    try:
        ext = file.filename.lower()
        file_bytes = file.read()
        if ext.endswith(('.xlsx', '.xls')):
            try:
                engine_val = 'openpyxl' if ext.endswith('.xlsx') else ('xlrd' if ext.endswith('.xls') else None)
                df = pd.read_excel(io.BytesIO(file_bytes), dtype=str, engine=engine_val)
            except Exception as e:
                if 'xlrd' in str(e):
                    return jsonify({
                        'error': 'Falta la librería xlrd en el servidor para leer archivos .xls antiguos. Ejecute: pip install xlrd>=2.0.1 y REINICIE EL SERVIDOR.'
                    }), 500
                raise e
        else:
            df = pd.read_csv(io.BytesIO(file_bytes), dtype=str, sep=None, engine='python')

        df.columns = df.columns.str.strip().str.upper()
        empresa_id = str(session.get('empresa_id'))

        cur = mysql.connection.cursor()
        try:
            cur.execute("SELECT nombre_comercial, tipo_empresa FROM empresas WHERE nit = %s LIMIT 1", (empresa_id,))
            emp_data = cur.fetchone()
        finally:
            cur.close()

        nombre_empresa = emp_data[0] if emp_data else session.get('empresa', 'Empresa')
        tipo_empresa = (emp_data[1] if emp_data and emp_data[1] else 'general')

        data_to_upsert = []
        eans_lote = []
        for _, row in df.iterrows():
            ean = str(row.get('EAN', '')).strip()
            producto = str(row.get('PRODUCTO', '')).strip()
            fabricante = str(row.get('FABRICANTE', '')).strip()
            embalaje = str(row.get('UNIDAD_EMBALAJE', 'UND')).strip().upper()
            if embalaje not in ['CAJA', 'DISPLAY']:
                embalaje = 'UND'

            if not ean or not producto or ean.upper() == 'NAN':
                continue

            eans_lote.append(ean)
            data_to_upsert.append((
                empresa_id, nombre_empresa, tipo_empresa, ean, ean,
                producto, fabricante, embalaje
            ))

        if data_to_upsert:
            eans_unicos = list(dict.fromkeys(eans_lote))
            for intento in range(3):
                cur_up = None
                try:
                    cur_up = mysql.connection.cursor()

                    # Bloqueo Pesimista por lotes sobre los EAN del inquilino previo a escritura (Ley 1 y Ley 5)
                    for idx_c in range(0, len(eans_unicos), 500):
                        chunk_eans = eans_unicos[idx_c:idx_c + 500]
                        placeholders = ','.join(['%s'] * len(chunk_eans))
                        cur_up.execute(
                            f"SELECT id FROM productos WHERE id_empresa = %s AND ean IN ({placeholders}) FOR UPDATE",
                            [empresa_id] + chunk_eans
                        )

                    cur_up.executemany("""
                        INSERT INTO productos (id_empresa, empresa, tipo_empresa, sku, ean, producto, fabricante, unidad_embalaje)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                        ON DUPLICATE KEY UPDATE
                        empresa = VALUES(empresa),
                        tipo_empresa = VALUES(tipo_empresa),
                        producto = VALUES(producto),
                        fabricante = VALUES(fabricante),
                        unidad_embalaje = VALUES(unidad_embalaje)
                    """, data_to_upsert)

                    _registrar_auditoria_bodegas(
                        cur_up,
                        'UPLOAD_PRODUCTOS_MASIVO',
                        {"cantidad_insertada": len(data_to_upsert)},
                        empresa_id_override=empresa_id,
                        empresa_nombre_override=nombre_empresa
                    )
                    mysql.connection.commit()
                    break
                except Exception as e:
                    mysql.connection.rollback()
                    if _es_error_concurrencia(e) and intento < 2:
                        time.sleep(0.5 * (intento + 1))
                        continue
                    raise e
                finally:
                    if cur_up:
                        cur_up.close()

        return jsonify({'message': f'✅ {len(data_to_upsert)} productos procesados y guardados correctamente.'})

    except Exception as e:
        mysql.connection.rollback()
        return jsonify({'error': f'Error en el archivo: {str(e)}'}), 500


@bp_bodegas.route('/api/bodegas/marcas', methods=['GET'])
@login_required_custom
@controlador_bodegas_required
def get_marcas():
    cur = None
    try:
        mysql.connection.commit()
        empresa_id = session.get('empresa_id')
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT DISTINCT IF(fabricante IS NULL OR fabricante = '', 'SIN MARCA', UPPER(fabricante)) as fabricante
            FROM productos
            WHERE id_empresa = %s
            ORDER BY fabricante ASC
        """, (empresa_id,))
        marcas = cur.fetchall()
        resp = jsonify(marcas)
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception:
        return jsonify([])
    finally:
        if cur:
            cur.close()


@bp_bodegas.route('/api/bodegas/productos_por_marca/<marca>', methods=['GET'])
@login_required_custom
@controlador_bodegas_required
def get_productos_por_marca(marca):
    cur = None
    try:
        mysql.connection.commit()
        empresa_id = session.get('empresa_id')
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

        if marca == 'SIN MARCA':
            cur.execute("""
                SELECT ean, producto, fabricante, unidad_embalaje
                FROM productos
                WHERE id_empresa = %s AND (fabricante IS NULL OR fabricante = '')
                ORDER BY producto ASC
            """, (empresa_id,))
        else:
            cur.execute("""
                SELECT ean, producto, fabricante, unidad_embalaje
                FROM productos
                WHERE id_empresa = %s AND UPPER(fabricante) = UPPER(%s)
                ORDER BY producto ASC
            """, (empresa_id, marca))

        productos = cur.fetchall()
        resp = jsonify(productos)
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception:
        return jsonify([])
    finally:
        if cur:
            cur.close()


@bp_bodegas.route('/api/bodegas/editar_producto', methods=['POST'])
@login_required_custom
@controlador_bodegas_required
def editar_producto():
    empresa_id = session.get('empresa_id')
    data = request.get_json(silent=True) or {}
    ean_original = data.get('ean_original')
    nuevo_ean = data.get('nuevo_ean')
    nuevo_nombre = data.get('producto')
    nueva_marca = data.get('marca')
    nuevo_embalaje = str(data.get('unidad_embalaje', 'UND')).strip().upper()
    if nuevo_embalaje not in ['CAJA', 'DISPLAY']:
        nuevo_embalaje = 'UND'

    if not ean_original or not nuevo_ean or not nuevo_nombre:
        return jsonify({'status': 'error', 'message': 'Faltan datos obligatorios'})

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor()
            cur.execute(
                "SELECT id FROM productos WHERE ean = %s AND id_empresa = %s FOR UPDATE",
                (ean_original, empresa_id)
            )
            if not cur.fetchone():
                mysql.connection.rollback()
                return jsonify({'status': 'error', 'message': 'Producto no encontrado en su empresa.'})

            cur.execute("""
                UPDATE productos
                SET ean = %s, sku = %s, producto = %s, fabricante = %s, unidad_embalaje = %s
                WHERE ean = %s AND id_empresa = %s
            """, (nuevo_ean, nuevo_ean, nuevo_nombre, nueva_marca, nuevo_embalaje, ean_original, empresa_id))

            _registrar_auditoria_bodegas(cur, 'EDITAR_PRODUCTO', data, empresa_id_override=empresa_id)
            mysql.connection.commit()
            return jsonify({'status': 'success', 'message': 'Producto actualizado correctamente'})

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            error_str = str(e)
            if "1062" in error_str and "Duplicate entry" in error_str:
                return jsonify({
                    'status': 'error',
                    'message': f'El EAN {nuevo_ean} ya está asignado a otro producto en el catálogo. Elimina el duplicado primero.'
                })
            return jsonify({'status': 'error', 'message': f'Error BD: {error_str}'})
        finally:
            if cur:
                cur.close()

    return jsonify({'status': 'error', 'message': 'Conflicto de concurrencia.'})


@bp_bodegas.route('/api/bodegas/eliminar_producto', methods=['POST'])
@login_required_custom
@controlador_bodegas_required
def eliminar_producto():
    empresa_id = session.get('empresa_id')
    data = request.get_json(silent=True) or {}
    ean = data.get('ean')

    if not ean:
        return jsonify({'status': 'error', 'message': 'EAN obligatorio'})

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor()
            cur.execute(
                "SELECT id FROM productos WHERE ean = %s AND id_empresa = %s FOR UPDATE",
                (ean, empresa_id)
            )
            cur.execute("DELETE FROM productos WHERE ean = %s AND id_empresa = %s", (ean, empresa_id))
            filas_afectadas = cur.rowcount

            if filas_afectadas > 0:
                _registrar_auditoria_bodegas(cur, 'ELIMINAR_PRODUCTO', data, empresa_id_override=empresa_id)
                mysql.connection.commit()
                return jsonify({'status': 'success', 'message': 'Producto eliminado'})
            else:
                mysql.connection.rollback()
                return jsonify({'status': 'error', 'message': 'No se encontró el registro'})

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'status': 'error', 'message': f'Error BD: {str(e)}'})
        finally:
            if cur:
                cur.close()

    return jsonify({'status': 'error', 'message': 'Conflicto de concurrencia.'})


@bp_bodegas.route('/api/bodegas/eliminar_marca', methods=['POST'])
@login_required_custom
@controlador_bodegas_required
def eliminar_marca():
    empresa_id = session.get('empresa_id')
    data = request.get_json(silent=True) or {}
    fabricante = data.get('fabricante')

    if not fabricante:
        return jsonify({'status': 'error', 'message': 'Marca obligatoria'})

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor()
            if fabricante == 'SIN MARCA':
                cur.execute(
                    "SELECT id FROM productos WHERE (fabricante IS NULL OR fabricante = '') AND id_empresa = %s FOR UPDATE",
                    (empresa_id,)
                )
                cur.execute(
                    "DELETE FROM productos WHERE (fabricante IS NULL OR fabricante = '') AND id_empresa = %s",
                    (empresa_id,)
                )
            else:
                cur.execute(
                    "SELECT id FROM productos WHERE UPPER(fabricante) = UPPER(%s) AND id_empresa = %s FOR UPDATE",
                    (fabricante, empresa_id)
                )
                cur.execute(
                    "DELETE FROM productos WHERE UPPER(fabricante) = UPPER(%s) AND id_empresa = %s",
                    (fabricante, empresa_id)
                )

            filas_afectadas = cur.rowcount
            if filas_afectadas > 0:
                _registrar_auditoria_bodegas(
                    cur,
                    'ELIMINAR_MARCA',
                    {**data, 'eliminados': filas_afectadas},
                    empresa_id_override=empresa_id
                )
                mysql.connection.commit()
                return jsonify({'status': 'success', 'message': f'Eliminados {filas_afectadas}'})
            else:
                mysql.connection.rollback()
                return jsonify({'status': 'error', 'message': 'No hay productos asociados a esta marca'})

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'status': 'error', 'message': f'Error BD: {str(e)}'})
        finally:
            if cur:
                cur.close()

    return jsonify({'status': 'error', 'message': 'Conflicto de concurrencia.'})


# ==============================================================================
# PROMOCIONES / KITS DE CLIENTES
# ==============================================================================
@bp_bodegas.route('/api/promociones/listar', methods=['GET'])
@login_required_custom
@controlador_bodegas_required
def listar_promociones():
    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT ean_promo, MAX(nombre_promo) as nombre_promo, MAX(estado) as estado,
                   COUNT(ean_componente) as total_componentes
            FROM promociones_clientes
            WHERE id_empresa = %s
            GROUP BY ean_promo
            ORDER BY MAX(created_at) DESC
        """, (session.get('empresa_id'),))
        promos = cur.fetchall()
        resp = jsonify(promos)
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception:
        return jsonify([])
    finally:
        if cur:
            cur.close()


@bp_bodegas.route('/api/promociones/detalle/<ean_promo>', methods=['GET'])
@login_required_custom
@controlador_bodegas_required
def detalle_promocion(ean_promo):
    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT p.ean_componente, p.nombre_componente, p.cajas_componente, p.fracciones_componente,
                   IFNULL(m.producto, 'Producto Desconocido') as descripcion_componente,
                   IFNULL(m.fabricante, 'N/A') as marca_componente
            FROM promociones_clientes p
            LEFT JOIN productos m ON (p.ean_componente = m.ean OR p.ean_componente = m.sku) AND p.id_empresa = m.id_empresa
            WHERE p.ean_promo = %s AND p.id_empresa = %s
        """, (ean_promo, session.get('empresa_id')))
        detalle = cur.fetchall()
        resp = jsonify(detalle)
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception:
        return jsonify([])
    finally:
        if cur:
            cur.close()


@bp_bodegas.route('/api/promociones/guardar', methods=['POST'])
@login_required_custom
@controlador_bodegas_required
def guardar_promocion():
    data = request.get_json(silent=True) or {}
    empresa_id = session.get('empresa_id')
    nombre_empresa = session.get('nombre_empresa', session.get('empresa', 'Empresa'))
    ean_promo = data.get('ean_promo')
    nombre_promo = data.get('nombre_promo')
    componentes = data.get('componentes', [])

    if not ean_promo or not componentes:
        return jsonify({'status': 'error', 'message': 'Faltan datos'})

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor()
            cur.execute(
                "SELECT id FROM promociones_clientes WHERE ean_promo = %s AND id_empresa = %s FOR UPDATE",
                (ean_promo, empresa_id)
            )
            cur.execute(
                "DELETE FROM promociones_clientes WHERE ean_promo = %s AND id_empresa = %s",
                (ean_promo, empresa_id)
            )

            data_to_insert = []
            for comp in componentes:
                data_to_insert.append((
                    nombre_empresa, empresa_id, ean_promo, nombre_promo,
                    comp['ean'], comp.get('nombre', ''), comp['cajas'], comp['unidades'], 'ACTIVO'
                ))

            if data_to_insert:
                cur.executemany("""
                    INSERT INTO promociones_clientes
                    (empresa, id_empresa, ean_promo, nombre_promo, ean_componente, nombre_componente, cajas_componente, fracciones_componente, estado)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """, data_to_insert)

            _registrar_auditoria_bodegas(
                cur,
                'GUARDAR_PROMOCION',
                data,
                empresa_id_override=empresa_id,
                empresa_nombre_override=nombre_empresa
            )
            mysql.connection.commit()
            return jsonify({'status': 'success', 'message': 'Promoción guardada'})
        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'status': 'error', 'message': 'Error al guardar'})
        finally:
            if cur:
                cur.close()

    return jsonify({'status': 'error', 'message': 'Conflicto de concurrencia.'})


@bp_bodegas.route('/api/promociones/estado', methods=['POST'])
@login_required_custom
@controlador_bodegas_required
def cambiar_estado_promocion():
    data = request.get_json(silent=True) or {}
    empresa_id = session.get('empresa_id')
    ean_promo = data.get('ean_promo')
    estado = data.get('estado')

    if not ean_promo or not estado:
        return jsonify({'status': 'error', 'message': 'Datos incompletos'})

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor()
            cur.execute(
                "SELECT id FROM promociones_clientes WHERE ean_promo = %s AND id_empresa = %s FOR UPDATE",
                (ean_promo, empresa_id)
            )
            cur.execute(
                "UPDATE promociones_clientes SET estado = %s WHERE ean_promo = %s AND id_empresa = %s",
                (estado, ean_promo, empresa_id)
            )
            _registrar_auditoria_bodegas(cur, 'ESTADO_PROMOCION', data, empresa_id_override=empresa_id)
            mysql.connection.commit()
            return jsonify({'status': 'success'})
        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'status': 'error'})
        finally:
            if cur:
                cur.close()

    return jsonify({'status': 'error'})


@bp_bodegas.route('/api/promociones/eliminar', methods=['POST'])
@login_required_custom
@controlador_bodegas_required
def eliminar_promocion():
    data = request.get_json(silent=True) or {}
    empresa_id = session.get('empresa_id')
    ean_promo = data.get('ean_promo')

    if not ean_promo:
        return jsonify({'status': 'error', 'message': 'EAN obligatorio'})

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor()
            cur.execute(
                "SELECT id FROM promociones_clientes WHERE ean_promo = %s AND id_empresa = %s FOR UPDATE",
                (ean_promo, empresa_id)
            )
            cur.execute(
                "DELETE FROM promociones_clientes WHERE ean_promo = %s AND id_empresa = %s",
                (ean_promo, empresa_id)
            )
            _registrar_auditoria_bodegas(cur, 'ELIMINAR_PROMOCION', data, empresa_id_override=empresa_id)
            mysql.connection.commit()
            return jsonify({'status': 'success'})
        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'status': 'error'})
        finally:
            if cur:
                cur.close()

    return jsonify({'status': 'error'})


# ==============================================================================
# VEHÍCULOS, DESPACHO E IMPRESIÓN DE ACTAS / LISTAS DE VERIFICACIÓN
# ==============================================================================
@bp_bodegas.route('/api/bodegas/vehiculos')
@login_required_custom
@controlador_bodegas_required
def get_vehiculos():
    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("SELECT id, placa FROM vehiculos WHERE id_empresa = %s", (session.get('empresa_id'),))
        data = cur.fetchall()
        resp = jsonify(data)
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception:
        return jsonify([])
    finally:
        if cur:
            cur.close()


@bp_bodegas.route('/bodegas/despachar_orden', methods=['POST'])
@login_required_custom
@controlador_bodegas_required
def despachar_orden():
    d = request.get_json(silent=True) or {}
    empresa_id = session.get('empresa_id')
    usuario_id = session.get('usuario_id')
    numero_orden = d.get('numero_orden')
    id_vehiculo = d.get('id_vehiculo')

    if not numero_orden:
        return jsonify({'error': 'Número de orden obligatorio.'}), 400

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

            # Filtro estricto multi-tenant sobre vehiculos (Ley 1)
            placa = 'N/A'
            if id_vehiculo and str(id_vehiculo) != '0':
                cur.execute(
                    "SELECT placa FROM vehiculos WHERE id = %s AND id_empresa = %s",
                    (id_vehiculo, empresa_id)
                )
                veh = cur.fetchone()
                if veh:
                    placa = veh['placa']

            # Bloqueo pesimista sobre los ítems de la orden y sobre el acta de despacho (Ley 5)
            cur.execute("""
                SELECT id, estado_actividad FROM picking_importacion_raw
                WHERE numero_orden_origen = %s AND id_empresa = %s
                FOR UPDATE
            """, (numero_orden, empresa_id))
            filas_orden = cur.fetchall()
            if not filas_orden:
                mysql.connection.rollback()
                return jsonify({'error': 'Orden no encontrada en su empresa.'}), 404

            pendientes_verif = [
                f for f in filas_orden
                if str(f.get('estado_actividad') or '').strip().upper() not in ('VERIFICADO', 'DESPACHADO', 'TERMINADO')
            ]
            if pendientes_verif:
                mysql.connection.rollback()
                return jsonify({
                    'error': f'No se puede despachar la orden #{numero_orden}: aún existen {len(pendientes_verif)} ítem(s) pendientes de verificación.'
                }), 400

            cur.execute("""
                UPDATE picking_importacion_raw
                SET estado_actividad = 'TERMINADO', id_vehiculo = %s, fecha_despacho = NOW(), id_supervisor_despacho = %s
                WHERE numero_orden_origen = %s AND id_empresa = %s
            """, (id_vehiculo, usuario_id, numero_orden, empresa_id))

            cur.execute("""
                SELECT id FROM actas_despacho_flotacarga
                WHERE numero_orden = %s AND id_empresa = %s
                FOR UPDATE
            """, (numero_orden, empresa_id))
            acta_existente = cur.fetchone()

            if acta_existente:
                cur.execute("""
                    UPDATE actas_despacho_flotacarga
                    SET placa_vehiculo = %s, id_supervisor_despacho = %s, foto_evidencia = %s,
                        firma_evidencia = %s, firma_supervisor = %s
                    WHERE numero_orden = %s AND id_empresa = %s
                """, (placa, usuario_id, d.get('foto'), d.get('firma'), d.get('firma_supervisor'), numero_orden, empresa_id))
            else:
                cur.execute("""
                    INSERT INTO actas_despacho_flotacarga
                    (id_empresa, numero_orden, placa_vehiculo, id_supervisor_despacho, foto_evidencia, firma_evidencia, firma_supervisor)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                """, (empresa_id, numero_orden, placa, usuario_id, d.get('foto'), d.get('firma'), d.get('firma_supervisor')))

            _registrar_auditoria_bodegas(
                cur,
                'DESPACHAR_ORDEN',
                {'numero_orden': numero_orden, 'id_vehiculo': id_vehiculo, 'placa_vehiculo': placa},
                empresa_id_override=empresa_id
            )

            mysql.connection.commit()
            return jsonify({'message': 'Orden despachada y acta generada correctamente.'})

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.5 * (intento + 1))
                continue
            return jsonify({'error': str(e)}), 500
        finally:
            if cur:
                cur.close()

    return jsonify({'error': 'Conflicto de concurrencia al despachar orden.'}), 500


@bp_bodegas.route('/bodegas/imprimir_lista_verificacion/<orden>')
@login_required_custom
@controlador_bodegas_required
def imprimir_lista_verificacion(orden):
    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT
                p.codigo_producto, p.descripcion_producto, p.cajas_verificadas, p.unidades_verificadas,
                p.nombre_auxiliar_asignado, uv.nombre as nombre_verificador_asignado, p.puerta_asignada,
                p.novedad_alistamiento
            FROM picking_importacion_raw p
            LEFT JOIN usuarios uv ON p.id_verificador = uv.id AND p.id_empresa = uv.empresa_id
            WHERE p.numero_orden_origen = %s AND p.id_empresa = %s
              AND p.estado_actividad IN ('VERIFICADO', 'DESPACHADO', 'TERMINADO')
            ORDER BY p.id ASC
        """, (orden, session.get('empresa_id')))
        items = cur.fetchall()

        if not items:
            return "Orden no encontrada o no verificada.", 404

        items_normales = [
            i for i in items
            if i.get('novedad_alistamiento') != 'FALTA_EXISTENCIAS'
            and ((i.get('cajas_verificadas') or 0) > 0 or (i.get('unidades_verificadas') or 0) > 0)
        ]
        fuente_prioritaria = list(items_normales) + list(items)
        base_head = items_normales[0] if items_normales else items[0]
        verif_real = next((i['nombre_verificador_asignado'] for i in items_normales if i.get('nombre_verificador_asignado')), None)
        if not verif_real:
            verif_real = next((i['nombre_verificador_asignado'] for i in items if i.get('nombre_verificador_asignado') and i.get('novedad_alistamiento') != 'FALTA_EXISTENCIAS'), None)
        head = dict(base_head)
        head['puerta_asignada'] = next((i['puerta_asignada'] for i in fuente_prioritaria if i.get('puerta_asignada')), None) or 'SIN PUERTA'
        head['nombre_verificador_asignado'] = verif_real or 'N/A'

        html = f"""
        <!DOCTYPE html>
        <html lang="es">
        <head>
            <meta charset="UTF-8">
            <title>Lista de Verificación - {orden}</title>
            <style>
                body {{ font-family: Arial, sans-serif; padding: 40px; color: #333; }}
                h1, h2, h3 {{ color: #000; text-align: center; margin: 5px 0; }}
                .header-box {{ border: 2px solid #000; padding: 20px; border-radius: 10px; margin-bottom: 30px; }}
                .info-grid {{ display: grid; grid-template-columns: 1fr 1fr; gap: 15px; margin-top: 15px; }}
                table {{ width: 100%; border-collapse: collapse; margin-top: 20px; margin-bottom: 30px; }}
                th, td {{ border: 1px solid #000; padding: 10px; text-align: left; font-size:14px; }}
                th {{ background: #f0f0f0; }}
                .check-box {{ width: 25px; height: 25px; border: 2px solid #000; display: inline-block; border-radius: 4px; }}
                .btn-print {{ display: block; margin: 0 auto 30px auto; padding: 15px 30px; background: #004e92; color: white; border: none; border-radius: 8px; font-size: 16px; font-weight: bold; cursor: pointer; }}
                .footer-bqa {{ margin-top: 40px; border-top: 1px solid #e2e8f0; padding-top: 16px; text-align: center; color: #64748b; font-size: 12px; font-weight: bold; }}
                @media print {{ .btn-print {{ display: none; }} body {{ padding: 0; }} }}
            </style>
        </head>
        <body>
            <div style="display: flex; justify-content: center; gap: 15px; margin-bottom: 30px;" class="no-print">
                <button class="btn-print" style="margin: 0; background: #475569;" onclick="window.location.href='/B_modulo_controlador_bodegas.html'">⬅ Volver al Dashboard</button>
                <button class="btn-print" style="margin: 0;" onclick="window.print()">🖨️ Imprimir Lista Física</button>
            </div>
            <style>@media print {{ .no-print {{ display: none !important; }} }}</style>
            <div class="header-box">
                <h1>LISTA DE VERIFICACIÓN FÍSICA PARA EL CONDUCTOR</h1>
                <h3>ORDEN DE PEDIDO: #{orden}</h3>
                <div class="info-grid">
                    <div><b>🏢 Muelle/Puerta:</b> {head.get('puerta_asignada', 'SIN PUERTA')}</div>
                    <div><b>✅ Verificador Autorizado:</b> {head.get('nombre_verificador_asignado', 'N/A')}</div>
                </div>
                <p style="margin-top: 15px; font-size: 0.9rem; color: #475569;"><em>Nota: Este documento es para la validación física en muelle. Una vez el transportador confirme estas cantidades, se procederá a recoger las firmas digitales y fotografía en el sistema para confirmar el despacho.</em></p>
            </div>
            <table>
                <thead>
                    <tr>
                        <th>Código</th><th>Producto</th><th>Alistador</th><th style="text-align:center;">Cajas</th><th style="text-align:center;">Unidades</th><th style="text-align:center;">Validación Conductor</th>
                    </tr>
                </thead>
                <tbody>
        """
        if items_normales:
            for item in items_normales:
                html += f"<tr><td>{item['codigo_producto'] or 'S/C'}</td><td>{item['descripcion_producto']}</td><td>{item['nombre_auxiliar_asignado'] or 'N/A'}</td><td style='text-align:center; font-weight:bold; font-size: 16px;'>{item['cajas_verificadas']}</td><td style='text-align:center; font-weight:bold; font-size: 16px;'>{item['unidades_verificadas']}</td><td style='text-align:center;'><span class='check-box'></span></td></tr>"
        else:
            html += "<tr><td colspan='6' style='text-align:center;'>No hay mercancía conforme</td></tr>"

        html += """
                </tbody>
            </table>
            <div style="margin-top: 50px; text-align: center; display: flex; justify-content: space-around;">
                <div>
                    <div style="width: 250px; border-bottom: 2px solid #000; margin-bottom: 10px;"></div>
                    <b>Firma del Conductor</b>
                </div>
                <div>
                    <div style="width: 250px; border-bottom: 2px solid #000; margin-bottom: 10px;"></div>
                    <b>Firma del Controlador / Despachador</b>
                </div>
            </div>
            <footer class="footer-bqa">BQA-ONE © 2026 |</footer>
        </body>
        </html>
        """
        return html
    except Exception as e:
        return str(e), 500
    finally:
        if cur:
            cur.close()


@bp_bodegas.route('/bodegas/imprimir_acta/<orden>')
@login_required_custom
@controlador_bodegas_required
def imprimir_acta(orden):
    cur = None
    try:
        mysql.connection.commit()
        empresa_id = session.get('empresa_id')
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT
                p.codigo_producto, p.descripcion_producto, p.cajas_verificadas, p.unidades_verificadas,
                p.nombre_auxiliar_asignado, uv.nombre as nombre_verificador_asignado, p.puerta_asignada, p.fecha_despacho, p.novedad_alistamiento,
                v.placa, u.nombre as supervisor, sup_nov.nombre as nombre_supervisor_novedad
            FROM picking_importacion_raw p
            LEFT JOIN vehiculos v ON p.id_vehiculo = v.id AND p.id_empresa = v.id_empresa
            LEFT JOIN usuarios u ON p.id_supervisor_despacho = u.id AND p.id_empresa = u.empresa_id
            LEFT JOIN usuarios sup_nov ON p.id_supervisor_novedad = sup_nov.id AND p.id_empresa = sup_nov.empresa_id
            LEFT JOIN usuarios uv ON p.id_verificador = uv.id AND p.id_empresa = uv.empresa_id
            WHERE p.numero_orden_origen = %s AND p.id_empresa = %s AND p.estado_actividad IN ('VERIFICADO', 'DESPACHADO', 'TERMINADO')
            ORDER BY p.id ASC
        """, (orden, empresa_id))
        items = cur.fetchall()

        cur.execute("""
            SELECT foto_evidencia, firma_evidencia, firma_supervisor, firma_verificador
            FROM actas_despacho_flotacarga
            WHERE numero_orden = %s AND id_empresa = %s
            ORDER BY id DESC LIMIT 1
        """, (orden, empresa_id))
        acta_info = cur.fetchone()

        if not items:
            return "Orden no encontrada o no verificada.", 404

        items_normales = [
            i for i in items
            if i.get('novedad_alistamiento') != 'FALTA_EXISTENCIAS'
            and ((i.get('cajas_verificadas') or 0) > 0 or (i.get('unidades_verificadas') or 0) > 0)
        ]
        fuente_prioritaria = list(items_normales) + list(items)
        base_head = items_normales[0] if items_normales else items[0]
        verif_real = next((i['nombre_verificador_asignado'] for i in items_normales if i.get('nombre_verificador_asignado')), None)
        if not verif_real:
            verif_real = next((i['nombre_verificador_asignado'] for i in items if i.get('nombre_verificador_asignado') and i.get('novedad_alistamiento') != 'FALTA_EXISTENCIAS'), None)
        head = dict(base_head)
        head['puerta_asignada'] = next((i['puerta_asignada'] for i in fuente_prioritaria if i.get('puerta_asignada')), None) or 'SIN PUERTA'
        head['placa'] = next((i['placa'] for i in fuente_prioritaria if i.get('placa')), None) or 'No Registrado'
        head['fecha_despacho'] = next((i['fecha_despacho'] for i in fuente_prioritaria if i.get('fecha_despacho')), None) or 'N/A'
        head['supervisor'] = next((i['supervisor'] for i in fuente_prioritaria if i.get('supervisor')), None) or 'N/A'
        head['nombre_verificador_asignado'] = verif_real or 'N/A'

        firma_cond_img = f"<img src='{acta_info['firma_evidencia']}' />" if acta_info and acta_info['firma_evidencia'] else ""
        firma_sup_img = f"<img src='{acta_info['firma_supervisor']}' />" if acta_info and acta_info['firma_supervisor'] else ""
        firma_verif_img = f"<img src='{acta_info['firma_verificador']}' />" if acta_info and acta_info['firma_verificador'] else ""
        foto_img = f"<img src='{acta_info['foto_evidencia']}' style='max-width:100%; max-height:400px; display:block; margin: 0 auto; border-radius: 8px;'/>" if acta_info and acta_info['foto_evidencia'] else ""

        empresa_actual = session.get('empresa', 'Empresa')
        nit_actual = session.get('empresa_id', '')

        html = f"""
        <!DOCTYPE html>
        <html lang="es">
        <head>
            <meta charset="UTF-8">
            <title>Acta de Entrega - {orden}</title>
            <style>
                body {{ font-family: Arial, sans-serif; padding: 40px; color: #333; }}
                h1, h2, h3 {{ color: #000; text-align: center; margin: 5px 0; }}
                .header-box {{ border: 2px solid #000; padding: 20px; border-radius: 10px; margin-bottom: 30px; }}
                .header-brand {{ display: flex; justify-content: space-between; align-items: center; margin-bottom: 15px; border-bottom: 1px dashed #ccc; padding-bottom: 15px; }}
                .header-brand h2 {{ margin: 0; font-size: 24px; color: #0f172a; text-align: left; }}
                .logo-cliente {{ max-height: 60px; max-width: 200px; object-fit: contain; }}
                .info-grid {{ display: grid; grid-template-columns: 1fr 1fr; gap: 15px; margin-top: 15px; }}
                table {{ width: 100%; border-collapse: collapse; margin-top: 20px; margin-bottom: 30px; }}
                th, td {{ border: 1px solid #000; padding: 10px; text-align: left; font-size:14px; }}
                th {{ background: #f0f0f0; }}
                .firmas {{ display: grid; grid-template-columns: 1fr 1fr 1fr; gap: 40px; margin-top: 60px; page-break-inside: avoid; }}
                .firma-col {{ display: flex; flex-direction: column; justify-content: flex-end; align-items: center; }}
                .firma-espacio {{ height: 100px; display: flex; align-items: flex-end; justify-content: center; margin-bottom: 5px; width: 100%; }}
                .firma-espacio img {{ max-height: 100px; max-width: 100%; object-fit: contain; }}
                .firma-linea {{ border-top: 2px solid #000; width: 100%; text-align: center; padding-top: 10px; font-size:15px; }}
                .btn-print {{ display: block; margin: 0 auto 30px auto; padding: 15px 30px; background: #004e92; color: white; border: none; border-radius: 8px; font-size: 16px; font-weight: bold; cursor: pointer; }}
                .footer-bqa {{ margin-top: 40px; border-top: 1px solid #e2e8f0; padding-top: 20px; display: flex; justify-content: center; align-items: center; gap: 15px; page-break-inside: avoid; }}
                .footer-bqa p {{ margin: 0; color: #64748b; font-size: 12px; font-weight: bold; }}
                .logo-bqa {{ height: 25px; object-fit: contain; }}
                @media print {{ .btn-print {{ display: none; }} body {{ padding: 0; }} }}
            </style>
        </head>
        <body>
            <div style="display: flex; justify-content: center; gap: 15px; margin-bottom: 30px;" class="no-print">
                <button class="btn-print" style="margin: 0; background: #475569;" onclick="window.location.href='/B_modulo_controlador_bodegas.html'">⬅ Volver al Dashboard</button>
                <button class="btn-print" style="margin: 0;" onclick="window.print()">🖨️ Imprimir Manifiesto</button>
            </div>
            <style>@media print {{ .no-print {{ display: none !important; }} }}</style>
            <div class="header-box">
                <div class="header-brand">
                    <h2>{empresa_actual}</h2>
                    <img src="/static/logo_{nit_actual}.png" alt="Logo Cliente" class="logo-cliente" onerror="this.style.display='none'">
                </div>
                <h1>MANIFIESTO DE CARGA Y ENTREGA (VERIFICADO)</h1>
                <h3>ORDEN DE PEDIDO: #{orden}</h3>
                <div class="info-grid">
                    <div><b>🏢 Muelle/Puerta:</b> {head.get('puerta_asignada', 'SIN PUERTA')}</div>
                    <div><b>🚚 Placa Vehículo:</b> {head.get('placa', 'No Registrado')}</div>
                    <div><b>👨‍✈️ Conductor:</b> El asignado al vehículo</div>
                    <div><b>📅 Fecha de Despacho:</b> {head.get('fecha_despacho', 'N/A')}</div>
                    <div><b>📋 Despachador (Sup):</b> {head.get('supervisor', 'N/A')}</div>
                    <div><b>✅ Verificador:</b> {head.get('nombre_verificador_asignado', 'N/A')}</div>
                </div>
            </div>
            <h3>Mercancía Verificada Conforme</h3>
            <table>
                <thead>
                    <tr>
                        <th>Código</th><th>Producto</th><th>Alistador</th><th style="text-align:center;">Cajas (Verif)</th><th style="text-align:center;">Unidades (Verif)</th>
                    </tr>
                </thead>
                <tbody>
        """
        if items_normales:
            for item in items_normales:
                html += f"<tr><td>{item['codigo_producto'] or 'S/C'}</td><td>{item['descripcion_producto']}</td><td>{item['nombre_auxiliar_asignado'] or 'N/A'}</td><td style='text-align:center; font-weight:bold;'>{item['cajas_verificadas']}</td><td style='text-align:center; font-weight:bold;'>{item['unidades_verificadas']}</td></tr>"
        else:
            html += "<tr><td colspan='5' style='text-align:center;'>No hay mercancía conforme</td></tr>"

        html += f"""
                </tbody>
            </table>
            <div class="firmas" style="page-break-inside: avoid;">
                <div class="firma-col">
                    <div class="firma-espacio">{firma_verif_img}</div>
                    <div class="firma-linea"><b>Verificador</b><br>{head.get('nombre_verificador_asignado', 'Firma Verificador')}</div>
                </div>
                <div class="firma-col">
                    <div class="firma-espacio">{firma_sup_img}</div>
                    <div class="firma-linea"><b>Supervisor Despacho</b><br>{head.get('supervisor', 'Firma Responsable')}</div>
                </div>
                <div class="firma-col">
                    <div class="firma-espacio">{firma_cond_img}</div>
                    <div class="firma-linea">
                        <b>Recibí Conforme (Conductor)</b><br>
                        El asignado al vehiculo
                    </div>
                </div>
            </div>
            <div style="margin-top: 40px; text-align:center; page-break-inside: avoid;">
                <h4 style="color:#64748b; margin-bottom: 15px;">Evidencia Fotográfica de Entrega</h4>
                {foto_img}
            </div>

            <footer class="footer-bqa">
                <p>BQA-ONE © 2026 |</p>
                <img src="/static/logo_energix360.png" alt="BQA-ONE" class="logo-bqa" onerror="this.style.display='none'">
            </footer>
        </body>
        </html>
        """
        return html
    except Exception as e:
        return str(e), 500
    finally:
        if cur:
            cur.close()


# ==============================================================================
# SECUENCIA DE ZONA Y KPIs HISTÓRICOS
# ==============================================================================
@bp_bodegas.route('/bodegas/api/ordenes_sin_secuencia')
@login_required_custom
@controlador_bodegas_required
def ordenes_sin_secuencia():
    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT
                numero_orden_origen as orden,
                DATE_FORMAT(MAX(fecha_carga), '%%Y-%%m-%%d %%H:%%i:%%s') as fecha_carga,
                MAX(zona) as zona,
                MAX(secuencia_alistamiento) as secuencia
            FROM picking_importacion_raw
            WHERE id_empresa = %s
            GROUP BY numero_orden_origen
            ORDER BY MAX(fecha_carga) DESC
        """, (session.get('empresa_id'),))
        data = cur.fetchall()
        resp = jsonify(data)
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception as e:
        print(f"Error en ordenes_sin_secuencia: {e}")
        return jsonify([])
    finally:
        if cur:
            cur.close()


@bp_bodegas.route('/bodegas/guardar_secuencia_zona', methods=['POST'])
@login_required_custom
@controlador_bodegas_required
def guardar_secuencia_zona():
    d = request.get_json(silent=True) or {}
    empresa_id = session.get('empresa_id')
    orden = d.get('orden')
    zona = d.get('zona')
    secuencia = d.get('secuencia')

    if not orden:
        return jsonify({'error': 'Orden obligatoria.'}), 400

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor()
            cur.execute("""
                SELECT id FROM picking_importacion_raw
                WHERE numero_orden_origen = %s AND id_empresa = %s
                FOR UPDATE
            """, (orden, empresa_id))

            cur.execute("""
                UPDATE picking_importacion_raw
                SET zona = %s, secuencia_alistamiento = %s
                WHERE numero_orden_origen = %s AND id_empresa = %s
            """, (zona, secuencia, orden, empresa_id))

            _registrar_auditoria_bodegas(cur, 'GUARDAR_SECUENCIA', d, empresa_id_override=empresa_id)
            mysql.connection.commit()
            return jsonify({'message': 'Zona y orden de secuencia actualizados correctamente.'})
        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'error': str(e)}), 500
        finally:
            if cur:
                cur.close()

    return jsonify({'error': 'Conflicto de concurrencia.'}), 500


@bp_bodegas.route('/api/bodegas/reportes/kpis_historico')
@login_required_custom
@controlador_bodegas_required
def kpis_historico():
    empresa_id = session.get('empresa_id')
    lapso = request.args.get('lapso', 'hoy')

    hoy = datetime.now()

    if lapso == 'hoy':
        fecha_inicio = hoy.date()
        fecha_fin = hoy.date()
        formato_grupo = '%Y-%m-%d %H:00'
    elif lapso == 'ayer':
        ayer = hoy - timedelta(days=1)
        fecha_inicio = ayer.date()
        fecha_fin = ayer.date()
        formato_grupo = '%Y-%m-%d %H:00'
    elif lapso == 'mes_anterior':
        primer_dia_este_mes = hoy.replace(day=1)
        ultimo_dia_mes_anterior = primer_dia_este_mes - timedelta(days=1)
        fecha_inicio = ultimo_dia_mes_anterior.replace(day=1).date()
        fecha_fin = ultimo_dia_mes_anterior.date()
        formato_grupo = '%Y-%m-%d'
    elif lapso == 'trimestre_anterior':
        trimestre_actual = (hoy.month - 1) // 3 + 1
        trimestre_anterior = trimestre_actual - 1 if trimestre_actual > 1 else 4
        ano_trimestre = hoy.year if trimestre_actual > 1 else hoy.year - 1
        mes_inicio = (trimestre_anterior - 1) * 3 + 1

        fecha_inicio = datetime(ano_trimestre, mes_inicio, 1).date()

        if trimestre_anterior == 1:
            mes_fin, dia_fin = 3, 31
        elif trimestre_anterior == 2:
            mes_fin, dia_fin = 6, 30
        elif trimestre_anterior == 3:
            mes_fin, dia_fin = 9, 30
        else:
            mes_fin, dia_fin = 12, 31

        fecha_fin = datetime(ano_trimestre, mes_fin, dia_fin).date()
        formato_grupo = '%Y-%m'
    else:
        fecha_inicio = hoy.date()
        fecha_fin = hoy.date()
        formato_grupo = '%Y-%m-%d'

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

        # 1. Global (Línea de tiempo)
        query_global = """
            SELECT
                DATE_FORMAT(fecha_creacion_orden, %s) as etiqueta,
                COUNT(DISTINCT numero_orden_origen) as total_pedidos,
                SUM(CASE WHEN estado_actividad IN ('VERIFICADO', 'DESPACHADO', 'TERMINADO') THEN 1 ELSE 0 END) as items_listos,
                COUNT(*) as total_items,
                AVG(CASE WHEN fecha_inicio_alistamiento IS NOT NULL AND fecha_fin_alistamiento IS NOT NULL
                         THEN TIMESTAMPDIFF(MINUTE, fecha_inicio_alistamiento, fecha_fin_alistamiento) ELSE NULL END) as tiempo_promedio_min
            FROM picking_importacion_raw
            WHERE id_empresa = %s
              AND DATE(fecha_creacion_orden) BETWEEN %s AND %s
            GROUP BY etiqueta
            ORDER BY etiqueta ASC
        """
        cur.execute(query_global, (formato_grupo, empresa_id, fecha_inicio, fecha_fin))
        datos_globales = list(cur.fetchall())

        # 2. Operarios Histórico
        query_operarios = """
            SELECT
                nombre_auxiliar_asignado as operario,
                COUNT(id) as items_completados,
                SUM(CASE WHEN novedad_alistamiento IS NOT NULL THEN 1 ELSE 0 END) as novedades,
                SUM(CASE WHEN fecha_inicio_alistamiento IS NOT NULL AND fecha_fin_alistamiento IS NOT NULL
                         THEN TIMESTAMPDIFF(MINUTE, fecha_inicio_alistamiento, fecha_fin_alistamiento) ELSE 0 END) as minutos_totales
            FROM picking_importacion_raw
            WHERE id_empresa = %s
              AND nombre_auxiliar_asignado IS NOT NULL
              AND estado_actividad IN ('ALISTADO', 'VERIFICADO', 'DESPACHADO', 'TERMINADO')
              AND DATE(fecha_fin_alistamiento) BETWEEN %s AND %s
            GROUP BY nombre_auxiliar_asignado
            ORDER BY items_completados DESC
        """
        cur.execute(query_operarios, (empresa_id, fecha_inicio, fecha_fin))
        ops_raw = cur.fetchall()

        operarios_kpis = []
        for op in ops_raw:
            op_d = dict(op)
            completados = int(op_d['items_completados'] or 0)
            novedades = int(op_d['novedades'] or 0)
            mins = float(op_d['minutos_totales'] or 0)

            op_d['velocidad'] = round(completados / mins, 2) if mins > 0 else 0.0
            op_d['indice_novedades'] = round((novedades / completados) * 100, 1) if completados > 0 else 0.0
            operarios_kpis.append(op_d)

        # 3. Verificadores Histórico (Aislamiento Multi-Tenant en JOIN con usuarios)
        query_verificadores = """
            SELECT
                u.nombre as verificador,
                COUNT(p.id) as items_verificados,
                SUM(CASE WHEN p.cajas_alistadas != p.cajas_verificadas OR p.unidades_alistadas != p.unidades_verificadas THEN 1 ELSE 0 END) as discrepancias
            FROM picking_importacion_raw p
            INNER JOIN usuarios u ON p.id_verificador = u.id AND p.id_empresa = u.empresa_id
            WHERE p.id_empresa = %s
              AND DATE(p.fecha_verificacion) BETWEEN %s AND %s
            GROUP BY u.nombre
            ORDER BY items_verificados DESC
        """
        cur.execute(query_verificadores, (empresa_id, fecha_inicio, fecha_fin))
        verif_raw = cur.fetchall()

        verificadores_kpis = []
        for v in verif_raw:
            v_d = dict(v)
            verificados = int(v_d['items_verificados'] or 0)
            discrepancias = int(v_d['discrepancias'] or 0)
            v_d['indice_discrepancia'] = round((discrepancias / verificados) * 100, 1) if verificados > 0 else 0.0
            verificadores_kpis.append(v_d)

        resp = jsonify({
            'global': datos_globales,
            'operarios': operarios_kpis,
            'verificadores': verificadores_kpis
        })
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception as e:
        print(f"Error reportes kpis historico: {e}")
        return jsonify({'global': [], 'operarios': [], 'verificadores': []})
    finally:
        if cur:
            cur.close()


# ==============================================================================
# LECTURA DE EXCEL IA (ALGORITMO INTELIGENTE CON REGLAS ESTRICTAS)
# ==============================================================================
def normalizar_codigo(valor):
    if pd.isna(valor) or str(valor).strip() == '':
        return ''
    val_str = str(valor).strip()
    if 'E' in val_str.upper():
        try:
            return str(int(float(valor)))
        except Exception:
            pass
    if val_str.endswith('.0'):
        return val_str[:-2]
    return val_str


def es_cadena_numerica(valor):
    if pd.isna(valor):
        return False
    v = str(valor).strip()
    if v.endswith('.0'):
        v = v[:-2]
    return v.isdigit()


def limpiar_texto(texto):
    if pd.isna(texto) or texto is None:
        return ""
    texto = str(texto).upper().strip()
    texto = ''.join(c for c in unicodedata.normalize('NFD', texto) if unicodedata.category(c) != 'Mn')
    texto = texto.replace(".", "")
    texto = re.sub(r'\s+', ' ', texto).strip()
    return texto


def match_keyword(celda_val, keywords):
    celda_clean = celda_val.replace('.', ' ').replace('_', ' ')
    words_in_cell = set(celda_clean.split())
    for k in keywords:
        if k == celda_val or k in words_in_cell:
            return True
    return False


@bp_bodegas.route('/bodegas/prevalidar_excel', methods=['POST'])
@login_required_custom
@controlador_bodegas_required
def prevalidar_excel():
    empresa_id = str(session.get('empresa_id'))
    archivos = request.files.getlist('file')

    if not archivos or all(f.filename == '' for f in archivos):
        return jsonify({'error': 'No se recibieron archivos'}), 400

    try:
        for file in archivos:
            if file.filename == '':
                continue
            filename = file.filename
            ext = file.filename.lower()
            file_bytes = file.read()
            file.seek(0)

            if ext.endswith('.csv'):
                df_raw = pd.read_csv(io.BytesIO(file_bytes), header=None, sep=None, engine='python', dtype=str, nrows=30)
            else:
                engine_val = 'openpyxl' if ext.endswith('.xlsx') else ('xlrd' if ext.endswith('.xls') else None)
                df_raw = pd.read_excel(io.BytesIO(file_bytes), header=None, dtype=str, engine=engine_val, nrows=30)

            df_raw = df_raw.fillna('')
            meta_orden = filename.split('.')[0].replace('_', ' ').strip()

            pedidos_keywords = ['PEDIDO N°', 'ORDEN NUMERO', 'PEDIDO NUMERO', 'ORDEN N°', 'PEDIDO', 'ORDEN', 'PLANILLA', 'REMISION', 'ENTREGA', 'DOC']

            for r in range(min(30, len(df_raw))):
                for c in range(min(30, len(df_raw.columns))):
                    celda_val = str(df_raw.iloc[r, c]).strip().upper()
                    if not celda_val or celda_val in ['NAN', 'NULL', 'NONE']:
                        continue

                    if any(k == celda_val for k in pedidos_keywords) or any(k in celda_val for k in pedidos_keywords):
                        if c + 1 < len(df_raw.columns) and str(df_raw.iloc[r, c + 1]).strip() and str(df_raw.iloc[r, c + 1]).strip().upper() != 'NAN':
                            meta_orden = str(df_raw.iloc[r, c + 1]).strip()
                        elif r + 1 < len(df_raw) and str(df_raw.iloc[r + 1, c]).strip() and str(df_raw.iloc[r + 1, c]).strip().upper() != 'NAN':
                            meta_orden = str(df_raw.iloc[r + 1, c]).strip()

            mysql.connection.commit()
            cur = mysql.connection.cursor()
            try:
                cur.execute(
                    "SELECT id FROM picking_importacion_raw WHERE id_empresa = %s AND numero_orden_origen = %s LIMIT 1",
                    (empresa_id, meta_orden)
                )
                existe = cur.fetchone()
            finally:
                cur.close()

            if existe:
                return jsonify({'existe': True, 'orden': meta_orden})

        return jsonify({'existe': False})
    except Exception as e:
        return jsonify({'error': f'Error pre-validando el archivo: {str(e)}'}), 500


# ==============================================================================
# PRE-VALIDACIÓN Y CREACIÓN DE PRODUCTOS FALTANTES (INTERCEPCIÓN DE EXCEL)
# ==============================================================================
@bp_bodegas.route('/api/bodegas/prevalidar_productos_excel', methods=['POST'])
@login_required_custom
@controlador_bodegas_required
def prevalidar_productos_excel():
    empresa_id = str(session.get('empresa_id'))
    archivos = request.files.getlist('file')

    if not archivos or all(f.filename == '' for f in archivos):
        return jsonify({'error': 'No se recibieron archivos'}), 400

    try:
        eans_desc_map = {}
        for file in archivos:
            if file.filename == '':
                continue
            ext = file.filename.lower()
            file_bytes = file.read()
            file.seek(0)

            if ext.endswith('.csv'):
                df_raw = pd.read_csv(io.BytesIO(file_bytes), header=None, sep=None, engine='python', dtype=str)
            else:
                engine_val = 'openpyxl' if ext.endswith('.xlsx') else ('xlrd' if ext.endswith('.xls') else None)
                df_raw = pd.read_excel(io.BytesIO(file_bytes), header=None, dtype=str, engine=engine_val)

            df_raw = df_raw.fillna('')

            def extraer_de_zona_temp(row, start_idx, end_idx):
                for col_idx in range(start_idx, min(end_idx + 1, len(row))):
                    val = str(row[col_idx]).strip()
                    if val.upper() not in ['NAN', 'NULL', 'NONE', '']:
                        return val
                return ""

            for i in range(len(df_raw)):
                row = df_raw.iloc[i]
                raw_code = extraer_de_zona_temp(row, 1, 4)
                raw_desc = extraer_de_zona_temp(row, 5, 11)

                if not raw_desc:
                    continue
                desc_clean = limpiar_texto(raw_desc)
                if desc_clean in ['DESCRIPCION', 'PRODUCTO', 'NOMBRE', 'ARTICULO', 'MERCANCIA', 'DETALLE']:
                    continue

                code_norm = normalizar_codigo(raw_code)
                if code_norm and es_cadena_numerica(code_norm):
                    desc_sugerida = re.sub(r'\.{2,}', '', str(raw_desc)).strip()
                    if code_norm not in eans_desc_map:
                        eans_desc_map[code_norm] = desc_sugerida

        if not eans_desc_map:
            return jsonify({'faltantes': []})

        eans_unicos = list(eans_desc_map.keys())
        eans_en_bd = set()
        faltantes = []

        chunk_size = 500
        mysql.connection.commit()
        cur = mysql.connection.cursor()
        try:
            for i in range(0, len(eans_unicos), chunk_size):
                chunk = eans_unicos[i:i + chunk_size]
                format_strings = ','.join(['%s'] * len(chunk))

                query = f"SELECT ean, sku FROM productos WHERE id_empresa = %s AND (ean IN ({format_strings}) OR sku IN ({format_strings}))"
                params = [empresa_id] + chunk + chunk

                cur.execute(query, params)
                db_prods = cur.fetchall()

                for p in db_prods:
                    if p[0]:
                        eans_en_bd.add(p[0])
                    if p[1]:
                        eans_en_bd.add(p[1])
        finally:
            cur.close()

        for ean, desc in eans_desc_map.items():
            if ean not in eans_en_bd:
                faltantes.append({'ean': ean, 'nombre': desc})

        return jsonify({'faltantes': faltantes})

    except Exception as e:
        return jsonify({'error': f'Error validando productos: {str(e)}'}), 500


@bp_bodegas.route('/api/bodegas/guardar_faltantes_excel', methods=['POST'])
@login_required_custom
@controlador_bodegas_required
def guardar_faltantes_excel():
    empresa_id = str(session.get('empresa_id'))
    empresa_nombre = str(session.get('nombre_empresa', session.get('empresa', 'Empresa')))
    tipo_empresa_actual = str(session.get('tipo_empresa') or 'general').strip() or 'general'
    data = request.get_json(silent=True) or {}
    productos_nuevos = data.get('productos', [])

    if not productos_nuevos:
        return jsonify({'status': 'error', 'message': 'No se enviaron productos para guardar.'})

    data_to_insert = []
    eans_lote = []
    for p in productos_nuevos:
        ean = str(p.get('ean') or '').strip()
        if not ean:
            continue
        fabricante = str(p.get('fabricante', 'GENERICO')).strip().upper()
        producto = str(p.get('producto', 'SIN NOMBRE')).strip().upper()
        embalaje = str(p.get('unidad_embalaje', 'UND')).strip().upper()

        if embalaje not in ['CAJA', 'DISPLAY']:
            embalaje = 'UND'

        eans_lote.append(ean)
        data_to_insert.append((empresa_id, empresa_nombre, tipo_empresa_actual, ean, ean, producto, fabricante, embalaje))

    eans_unicos = list(dict.fromkeys(eans_lote))

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor()
            if data_to_insert:
                # Bloqueo pesimista sobre productos existentes en el inquilino previo a upsert (Ley 1 y Ley 5)
                for idx_c in range(0, len(eans_unicos), 500):
                    chunk_eans = eans_unicos[idx_c:idx_c + 500]
                    placeholders = ','.join(['%s'] * len(chunk_eans))
                    cur.execute(
                        f"SELECT id FROM productos WHERE id_empresa = %s AND ean IN ({placeholders}) FOR UPDATE",
                        [empresa_id] + chunk_eans
                    )

                cur.executemany("""
                    INSERT INTO productos (id_empresa, empresa, tipo_empresa, sku, ean, producto, fabricante, unidad_embalaje)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON DUPLICATE KEY UPDATE
                    producto = VALUES(producto),
                    fabricante = VALUES(fabricante),
                    unidad_embalaje = VALUES(unidad_embalaje)
                """, data_to_insert)

                _registrar_auditoria_bodegas(
                    cur,
                    'INSERCION_MASIVA_FALTANTES_EXCEL',
                    {"productos": productos_nuevos},
                    empresa_id_override=empresa_id,
                    empresa_nombre_override=empresa_nombre
                )
                mysql.connection.commit()

            return jsonify({'status': 'success', 'message': 'Productos guardados exitosamente.'})
        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.5 * (intento + 1))
                continue
            return jsonify({'status': 'error', 'message': str(e)}), 500
        finally:
            if cur:
                cur.close()

    return jsonify({'status': 'error', 'message': 'Conflicto de concurrencia.'}), 500


@bp_bodegas.route('/bodegas/upload_excel', methods=['POST'])
@login_required_custom
@controlador_bodegas_required
def upload_excel():
    empresa_id = str(session.get('empresa_id'))

    archivos = request.files.getlist('file')
    if not archivos or all(f.filename == '' for f in archivos):
        return jsonify({'error': 'No se recibieron archivos'}), 400

    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor()
        try:
            # --- CARGA DE CATÁLOGOS MAESTROS Y ALIAS APRENDIDOS EN MEMORIA (LEY 1) ---
            cur.execute(
                "SELECT sku, ean, producto, fabricante, factor_conversion, unidad_embalaje FROM productos WHERE id_empresa = %s",
                (empresa_id,)
            )
            db_products = cur.fetchall()

            cur.execute(
                "SELECT ean_promo, nombre_promo, ean_componente, cajas_componente, fracciones_componente FROM promociones_clientes WHERE id_empresa = %s AND estado = 'ACTIVO'",
                (empresa_id,)
            )
            db_promos = cur.fetchall()

            cur.execute(
                "SELECT descripcion_origen, ean_correcto FROM maestra_alias_empresas WHERE id_empresa = %s",
                (empresa_id,)
            )
            db_alias = cur.fetchall()
        finally:
            cur.close()

        maestra_productos_ean = {}
        maestra_productos_nombre = {}
        maestra_productos_nombre_lista = {}

        for row in db_products:
            sku_val = normalizar_codigo(row[0])
            ean_val = normalizar_codigo(row[1])
            desc_original = str(row[2]).strip() if row[2] else ""
            desc_limpia = limpiar_texto(desc_original)
            marca_original = str(row[3]).strip() if row[3] and str(row[3]).upper() != 'NAN' else "GENERICO"
            factor_conversion = int(row[4]) if len(row) > 4 and row[4] else 1
            unidad_embalaje = str(row[5]).strip().upper() if len(row) > 5 and row[5] else 'UND'

            item_data = {
                'desc': desc_original,
                'marca': marca_original,
                'ean': ean_val or sku_val,
                'factor_conversion': factor_conversion,
                'unidad_embalaje': unidad_embalaje
            }

            if ean_val:
                maestra_productos_ean[ean_val] = item_data
            if sku_val:
                maestra_productos_ean[sku_val] = item_data
            if desc_limpia:
                maestra_productos_nombre[desc_limpia] = item_data
                if desc_limpia not in maestra_productos_nombre_lista:
                    maestra_productos_nombre_lista[desc_limpia] = {}
                maestra_productos_nombre_lista[desc_limpia][unidad_embalaje] = item_data

        # Integrar alias previamente aprendidos por el inquilino
        for al_row in db_alias:
            desc_al_limpia = limpiar_texto(al_row[0])
            ean_al = normalizar_codigo(al_row[1])
            if desc_al_limpia and ean_al and ean_al in maestra_productos_ean:
                maestra_productos_nombre[desc_al_limpia] = maestra_productos_ean[ean_al]

        diccionario_promos = {}
        maestra_promos_nombre = {}

        for row in db_promos:
            p_padre = normalizar_codigo(row[0]).upper()
            p_nombre = str(row[1]).strip() if row[1] else "PROMO"
            p_hijo = normalizar_codigo(row[2]).upper()
            p_cajas = int(row[3]) if row[3] is not None else 0
            p_fracc = int(row[4]) if row[4] is not None else 0

            if p_padre not in diccionario_promos:
                diccionario_promos[p_padre] = {'nombre': p_nombre, 'componentes': []}
                nombre_promo_limpio = limpiar_texto(p_nombre)
                if nombre_promo_limpio:
                    maestra_promos_nombre[nombre_promo_limpio] = p_padre

            diccionario_promos[p_padre]['componentes'].append({
                'ean': p_hijo,
                'cajas': p_cajas,
                'fracciones': p_fracc
            })

        resultados_exito = []
        resultados_error = []
        total_items_insertados = 0

        for file in archivos:
            if file.filename == '':
                continue
            filename = file.filename

            try:
                ext = file.filename.lower()
                file_bytes = file.read()
                if ext.endswith('.csv'):
                    df_raw = pd.read_csv(io.BytesIO(file_bytes), header=None, sep=None, engine='python', dtype=str)
                else:
                    try:
                        engine_val = 'openpyxl' if ext.endswith('.xlsx') else ('xlrd' if ext.endswith('.xls') else None)
                        df_raw = pd.read_excel(io.BytesIO(file_bytes), header=None, dtype=str, engine=engine_val)
                    except Exception as e:
                        if 'xlrd' in str(e):
                            resultados_error.append(
                                f"❌ {filename}: Falta la librería 'xlrd' en el servidor para leer archivos .xls antiguos. Por favor instálela y REINICIE EL SERVIDOR."
                            )
                            continue
                        raise e

                df_raw = df_raw.fillna('')

                # 1. Detectar Meta-Data (Zona y Pedido)
                meta_zona = 'GENERAL'
                meta_orden = filename.split('.')[0].replace('_', ' ').strip()

                raw_head = [str(x).strip().upper() for x in df_raw.head(20).values.flatten() if pd.notna(x)]
                text_dump = " ".join(raw_head)

                match_zona = re.search(r'(ZONA|RUTA|UBICACION|DESTINO)\s*[:#]?\s*(\w+)', text_dump)
                if match_zona:
                    meta_zona = match_zona.group(2)

                meta_fecha = datetime.now().strftime('%Y-%m-%d')
                match_fecha = re.search(r'(\d{2,4}[-/]\d{2}[-/]\d{2,4})', text_dump)
                if match_fecha:
                    meta_fecha = match_fecha.group(1)

                pedidos_keywords = ['PEDIDO N°', 'ORDEN NUMERO', 'PEDIDO NUMERO', 'ORDEN N°', 'PEDIDO', 'ORDEN', 'PLANILLA', 'REMISION', 'ENTREGA', 'DOC']

                for r in range(min(30, len(df_raw))):
                    for c in range(min(30, len(df_raw.columns))):
                        celda_val = str(df_raw.iloc[r, c]).strip().upper()
                        if not celda_val or celda_val in ['NAN', 'NULL', 'NONE']:
                            continue

                        if meta_zona == 'GENERAL':
                            if celda_val == 'ZONA' or celda_val == 'RUTA':
                                if c + 1 < len(df_raw.columns) and str(df_raw.iloc[r, c + 1]).strip() and str(df_raw.iloc[r, c + 1]).strip().upper() != 'NAN':
                                    meta_zona = str(df_raw.iloc[r, c + 1]).strip()
                                elif r + 1 < len(df_raw) and str(df_raw.iloc[r + 1, c]).strip() and str(df_raw.iloc[r + 1, c]).strip().upper() != 'NAN':
                                    meta_zona = str(df_raw.iloc[r + 1, c]).strip()

                        if any(k == celda_val for k in pedidos_keywords) or any(k in celda_val for k in pedidos_keywords):
                            if c + 1 < len(df_raw.columns) and str(df_raw.iloc[r, c + 1]).strip() and str(df_raw.iloc[r, c + 1]).strip().upper() != 'NAN':
                                meta_orden = str(df_raw.iloc[r, c + 1]).strip()
                            elif r + 1 < len(df_raw) and str(df_raw.iloc[r + 1, c]).strip() and str(df_raw.iloc[r + 1, c]).strip().upper() != 'NAN':
                                meta_orden = str(df_raw.iloc[r + 1, c]).strip()

                # 2. Extracción por Zonas Estrictas (Zone Mapping)
                data_to_insert = []
                fecha_creacion = datetime.now()

                calculo_total_cajas = 0
                calculo_total_unidades = 0
                calculo_marcas_presentes = set()

                lineas_detectadas = 0
                lineas_ignoradas = 0
                sub_items_generados = 0

                def extraer_de_zona(row, start_idx, end_idx, is_numeric=False):
                    for col_idx in range(start_idx, min(end_idx + 1, len(row))):
                        val = str(row[col_idx]).strip()
                        if val.upper() in ['NAN', 'NULL', 'NONE', '']:
                            continue
                        if is_numeric:
                            if es_cadena_numerica(val):
                                return int(float(val))
                        else:
                            return val
                    return 0 if is_numeric else ""

                for i in range(len(df_raw)):
                    row = df_raw.iloc[i]

                    raw_code = extraer_de_zona(row, 1, 4, is_numeric=False)
                    raw_desc = extraer_de_zona(row, 5, 11, is_numeric=False)
                    cajas = extraer_de_zona(row, 12, 14, is_numeric=True)
                    unidades = extraer_de_zona(row, 15, 18, is_numeric=True)

                    if not raw_desc:
                        continue

                    desc_clean = limpiar_texto(raw_desc)
                    if desc_clean in ['DESCRIPCION', 'PRODUCTO', 'NOMBRE', 'ARTICULO', 'MERCANCIA', 'DETALLE']:
                        continue

                    if cajas <= 0 and unidades <= 0:
                        lineas_ignoradas += 1
                        continue

                    lineas_detectadas += 1
                    raw_desc = re.sub(r'[\.\s]+$', '', raw_desc).strip()
                    raw_code = normalizar_codigo(raw_code)

                    final_ean = raw_code
                    final_desc = raw_desc
                    final_marca = 'GENERICO'
                    auth = False

                    match_encontrado = False
                    es_promo = False

                    if final_ean:
                        if final_ean in diccionario_promos:
                            es_promo = True
                            match_encontrado = True
                        elif final_ean in maestra_productos_ean:
                            prod_db = maestra_productos_ean[final_ean]
                            final_desc = prod_db['desc']
                            final_marca = prod_db['marca']
                            match_encontrado = True

                            if prod_db['unidad_embalaje'] in ['CAJA', 'CJ', 'CAJAS'] and unidades > 0 and cajas == 0:
                                cajas = unidades
                                unidades = 0
                            elif prod_db['unidad_embalaje'] not in ['CAJA', 'CJ', 'CAJAS'] and cajas > 0 and unidades == 0:
                                unidades = cajas
                                cajas = 0

                    if not match_encontrado and final_desc:
                        desc_limpia = limpiar_texto(final_desc)

                        if desc_limpia in maestra_promos_nombre:
                            final_ean = maestra_promos_nombre[desc_limpia]
                            es_promo = True
                            match_encontrado = True
                        elif desc_limpia in maestra_productos_nombre:
                            prod_db = maestra_productos_nombre[desc_limpia]
                            final_ean = prod_db['ean']
                            final_desc = prod_db['desc']
                            final_marca = prod_db['marca']
                            match_encontrado = True

                            if prod_db['unidad_embalaje'] in ['CAJA', 'CJ', 'CAJAS'] and unidades > 0 and cajas == 0:
                                cajas = unidades
                                unidades = 0
                            elif prod_db['unidad_embalaje'] not in ['CAJA', 'CJ', 'CAJAS'] and cajas > 0 and unidades == 0:
                                unidades = cajas
                                cajas = 0

                    if match_encontrado:
                        auth = True
                    else:
                        final_marca = 'NO EN BASE DE DATOS'
                        if not final_ean:
                            final_ean = 'SIN_CODIGO'

                    if es_promo:
                        promo_info = diccionario_promos[final_ean]
                        nombre_promo = promo_info['nombre']

                        factor_promo = 1
                        if final_ean in maestra_productos_ean:
                            factor_promo = maestra_productos_ean[final_ean].get('factor_conversion', 1)

                        total_promos_pedidas = (cajas * factor_promo) + unidades

                        for comp in promo_info['componentes']:
                            hijo_code = comp['ean']
                            hijo_cajas_total = total_promos_pedidas * comp['cajas']
                            hijo_unid_total = total_promos_pedidas * comp['fracciones']
                            hijo_desc = f"ITEM SIN NOMBRE ({hijo_code})"
                            hijo_marca = 'GENERICO'

                            if hijo_code in maestra_productos_ean:
                                hijo_desc = maestra_productos_ean[hijo_code]['desc']
                                hijo_marca = maestra_productos_ean[hijo_code]['marca']

                            hijo_desc_visual = f"{hijo_desc} (Kit: {nombre_promo})"

                            if hijo_cajas_total > 0 or hijo_unid_total > 0:
                                data_to_insert.append((
                                    empresa_id, meta_orden, meta_zona, hijo_code, raw_code,
                                    hijo_desc_visual, hijo_marca, hijo_cajas_total, 0, hijo_unid_total, 0,
                                    'PENDIENTE', fecha_creacion, meta_fecha, auth
                                ))
                                calculo_total_cajas += hijo_cajas_total
                                calculo_total_unidades += hijo_unid_total
                                calculo_marcas_presentes.add(hijo_marca)
                                sub_items_generados += 1
                    else:
                        palabras_clave_promo = ['OFE ', 'OFERTA', 'PROMO', 'KIT ', 'COMBO', 'PAGUE ']
                        desc_upper = str(final_desc).upper() if final_desc else ""
                        es_huerfana = any(k in desc_upper for k in palabras_clave_promo)

                        if match_encontrado:
                            es_huerfana = False

                        estado_insert = 'PROMO_HUERFANA' if es_huerfana else 'PENDIENTE'
                        auth_insert = False if es_huerfana else auth

                        if cajas > 0 and unidades > 0 and not es_huerfana:
                            ean_caja = final_ean
                            marca_caja = final_marca
                            desc_caja = final_desc
                            auth_caja = auth_insert

                            ean_und = final_ean
                            marca_und = final_marca
                            desc_und = final_desc
                            auth_und = auth_insert

                            desc_limpia_split = limpiar_texto(final_desc)
                            found_caja = False
                            found_und = False

                            if desc_limpia_split in maestra_productos_nombre_lista:
                                ops = maestra_productos_nombre_lista[desc_limpia_split]

                                for k in ['CAJA', 'CJ', 'CAJAS']:
                                    if k in ops:
                                        ean_caja = ops[k]['ean']
                                        marca_caja = ops[k]['marca']
                                        desc_caja = ops[k]['desc']
                                        auth_caja = True
                                        found_caja = True
                                        break

                                for k in ['UND', 'UNIDADES', 'UNIDAD', '']:
                                    if k in ops:
                                        ean_und = ops[k]['ean']
                                        marca_und = ops[k]['marca']
                                        desc_und = ops[k]['desc']
                                        auth_und = True
                                        found_und = True
                                        break

                            if not found_caja:
                                ean_caja = 'SIN_CODIGO'
                                marca_caja = 'NO EN BASE DE DATOS'
                                auth_caja = False
                                desc_caja = final_desc

                            if not found_und:
                                ean_und = 'SIN_CODIGO'
                                marca_und = 'NO EN BASE DE DATOS'
                                auth_und = False
                                desc_und = final_desc

                            data_to_insert.append((empresa_id, meta_orden, meta_zona, ean_caja, raw_code, desc_caja, marca_caja, cajas, 0, 0, 0, estado_insert, fecha_creacion, meta_fecha, auth_caja))
                            data_to_insert.append((empresa_id, meta_orden, meta_zona, ean_und, raw_code, desc_und, marca_und, 0, 0, unidades, 0, estado_insert, fecha_creacion, meta_fecha, auth_und))

                            calculo_total_cajas += cajas
                            calculo_total_unidades += unidades
                            calculo_marcas_presentes.add(marca_caja)
                            calculo_marcas_presentes.add(marca_und)
                            sub_items_generados += 1
                        else:
                            data_to_insert.append((empresa_id, meta_orden, meta_zona, final_ean, raw_code, final_desc, final_marca, cajas, 0, unidades, 0, estado_insert, fecha_creacion, meta_fecha, auth_insert))
                            calculo_total_cajas += cajas
                            calculo_total_unidades += unidades
                            calculo_marcas_presentes.add(final_marca)

                if data_to_insert:
                    query = """
                        INSERT INTO picking_importacion_raw
                        (id_empresa, numero_orden_origen, zona, codigo_producto, ean_leido, descripcion_producto, marca,
                         cajas_calculadas, cajas_alistadas, unidades_calculadas, unidades_alistadas, estado_actividad,
                         fecha_creacion_orden, fecha_entrega_orden, autorizacion_alistamiento)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """
                    orden_duplicada = False
                    for intento in range(3):
                        cur_ins = None
                        try:
                            cur_ins = mysql.connection.cursor()

                            # Bloqueo Pesimista (FOR UPDATE) para impedir colisión de órdenes concurrentes (Ley 1 y Ley 5)
                            cur_ins.execute(
                                "SELECT id FROM picking_importacion_raw WHERE id_empresa = %s AND numero_orden_origen = %s LIMIT 1 FOR UPDATE",
                                (empresa_id, meta_orden)
                            )
                            if cur_ins.fetchone():
                                mysql.connection.rollback()
                                orden_duplicada = True
                                break

                            cur_ins.executemany(query, data_to_insert)

                            # Auditoría Global BQA-ONE atómica en la misma transacción (Ley 8)
                            _registrar_auditoria_bodegas(
                                cur_ins,
                                'UPLOAD_EXCEL_PICKING',
                                {
                                    'archivo': filename,
                                    'numero_orden_origen': meta_orden,
                                    'zona': meta_zona,
                                    'lineas_insertadas': len(data_to_insert),
                                    'total_cajas': calculo_total_cajas,
                                    'total_unidades': calculo_total_unidades
                                },
                                empresa_id_override=empresa_id
                            )
                            mysql.connection.commit()
                            break
                        except Exception as db_e:
                            mysql.connection.rollback()
                            if _es_error_concurrencia(db_e) and intento < 2:
                                time.sleep(0.5 * (intento + 1))
                                continue
                            raise db_e
                        finally:
                            if cur_ins:
                                cur_ins.close()

                    if orden_duplicada:
                        resultados_error.append(f"❌ {filename}: La orden #{meta_orden} ya se encuentra cargada.")
                    else:
                        resultados_exito.append(
                            f"✅ {meta_orden}\n"
                            f"📊 Reporte de Carga Transparente:\n"
                            f"• Líneas detectadas en Excel: {lineas_detectadas}\n"
                            f"• Líneas ignoradas (Cantidades en cero/Cabeceras): {lineas_ignoradas}\n"
                            f"• Desdoblamientos (Cajas/Unidades o Kits): +{sub_items_generados} líneas generadas\n"
                            f"• Total final de líneas a preparar en Bodega: {len(data_to_insert)}\n"
                            f"• Auditoría Final: {calculo_total_cajas} Cajas y {calculo_total_unidades} Unidades."
                        )
                        total_items_insertados += len(data_to_insert)
                else:
                    resultados_error.append(f"❌ {filename}: Sin items válidos para insertar.")

            except Exception as e:
                resultados_error.append(f"❌ {filename}: Error de lectura ({str(e)})")

        mensaje_alerta = ""
        if resultados_exito:
            mensaje_alerta += "\n\n".join(resultados_exito) + "\n\n"
        if resultados_error:
            mensaje_alerta += "NO SE PUDIERON SUBIR:\n" + "\n".join(resultados_error)

        return jsonify({'message': mensaje_alerta, 'recargar': len(resultados_exito) > 0})
    except Exception as e:
        return jsonify({'error': f'Error crítico procesando carga: {str(e)}'}), 500


@bp_bodegas.route('/api/bodegas/reportes/importacion')
@login_required_custom
@controlador_bodegas_required
def reporte_importacion():
    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT
                numero_orden_origen as orden,
                MAX(zona) as zona,
                COUNT(*) as total_items,
                SUM(CASE WHEN estado_actividad IN ('ALISTADO', 'VERIFICADO', 'DESPACHADO', 'TERMINADO') THEN 1 ELSE 0 END) as items_procesados,
                MAX(fecha_carga) as fecha_carga
            FROM picking_importacion_raw
            WHERE id_empresa = %s
            GROUP BY numero_orden_origen
            ORDER BY MAX(fecha_carga) DESC LIMIT 100
        """, (session.get('empresa_id'),))
        data = cur.fetchall()

        for row in data:
            if isinstance(row['fecha_carga'], datetime):
                row['fecha_carga'] = row['fecha_carga'].strftime('%Y-%m-%d %H:%M:%S')

        resp = jsonify(data)
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception as e:
        print(f"Error reporte importacion: {e}")
        return jsonify([])
    finally:
        if cur:
            cur.close()


@bp_bodegas.route('/api/bodegas/offline', methods=['POST'])
@login_required_custom
@acceso_wms_general_required
def set_offline():
    """
    Marca al usuario WMS (Controlador, Operador o Verificador) como desconectado
    con aislamiento estricto Multi-Tenant, Bloqueo Pesimista y Auditoría Ley 8.
    """
    usuario_id = session.get('usuario_id')
    empresa_id = session.get('empresa_id')
    if not usuario_id or not empresa_id:
        return jsonify({'status': 'ok'})

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor()
            cur.execute("""
                SELECT ma.id_usuario
                FROM monitoreo_actividad ma
                INNER JOIN usuarios u ON ma.id_usuario = u.id
                WHERE ma.id_usuario = %s AND u.empresa_id = %s
                FOR UPDATE
            """, (usuario_id, empresa_id))

            cur.execute("""
                UPDATE monitoreo_actividad ma
                INNER JOIN usuarios u ON ma.id_usuario = u.id
                SET ma.ultima_actividad = DATE_SUB(NOW(), INTERVAL 1 MINUTE)
                WHERE ma.id_usuario = %s AND u.empresa_id = %s
            """, (usuario_id, empresa_id))

            _registrar_auditoria_bodegas(
                cur,
                'CIERRE_PRESENCIA_WMS_OFFLINE',
                {'usuario_id': usuario_id},
                empresa_id_override=empresa_id
            )

            mysql.connection.commit()
            return jsonify({'status': 'ok'})
        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.3 * (intento + 1))
                continue
            return jsonify({'status': 'error', 'message': str(e)})
        finally:
            if cur:
                cur.close()

    return jsonify({'status': 'ok'})


@bp_bodegas.route('/api/bodegas/rutas_picking', methods=['GET'])
@login_required_custom
@controlador_bodegas_required
def get_rutas_picking():
    empresa_id = session.get('empresa_id')
    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT m.marca, IFNULL(crp.secuencia_picking, 9999) as secuencia_picking
            FROM (
                SELECT UPPER(fabricante) as marca FROM productos WHERE id_empresa = %s AND fabricante IS NOT NULL AND fabricante != ''
                UNION
                SELECT UPPER(marca) as marca FROM picking_importacion_raw WHERE id_empresa = %s AND marca IS NOT NULL AND marca != ''
            ) m
            LEFT JOIN configuracion_rutas_picking crp ON m.marca = crp.marca AND crp.id_empresa = %s
            ORDER BY secuencia_picking ASC, m.marca ASC
        """, (empresa_id, empresa_id, empresa_id))
        data = cur.fetchall()
        resp = jsonify(data)
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception as e:
        print(f"Error rutas picking: {e}")
        return jsonify([])
    finally:
        if cur:
            cur.close()


@bp_bodegas.route('/api/bodegas/guardar_rutas_picking', methods=['POST'])
@login_required_custom
@controlador_bodegas_required
def guardar_rutas_picking():
    empresa_id = session.get('empresa_id')
    d = request.get_json(silent=True) or {}
    rutas = d.get('rutas', [])

    if not rutas:
        return jsonify({'status': 'success', 'message': 'Sin cambios en rutas de picking.'})

    data_to_insert = [(empresa_id, str(r['marca']).upper(), int(r['secuencia'])) for r in rutas]

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor()
            cur.execute(
                "SELECT id FROM configuracion_rutas_picking WHERE id_empresa = %s FOR UPDATE",
                (empresa_id,)
            )
            cur.executemany("""
                INSERT INTO configuracion_rutas_picking (id_empresa, marca, secuencia_picking)
                VALUES (%s, %s, %s)
                ON DUPLICATE KEY UPDATE secuencia_picking = VALUES(secuencia_picking)
            """, data_to_insert)

            _registrar_auditoria_bodegas(cur, 'GUARDAR_RUTAS_PICKING', d, empresa_id_override=empresa_id)
            mysql.connection.commit()
            return jsonify({'status': 'success', 'message': 'Rutas de picking guardadas correctamente.'})
        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'status': 'error', 'message': str(e)})
        finally:
            if cur:
                cur.close()

    return jsonify({'status': 'error', 'message': 'Conflicto de concurrencia.'})


# ==============================================================================
# CRUD DE USUARIOS PARA CONTROLADOR (LÍMITE DE 8, SOLO WMS, VÍNCULO id_perfil)
# ==============================================================================
@bp_bodegas.route('/api/bodegas/usuarios', methods=['GET'])
@login_required_custom
@controlador_bodegas_required
def listar_usuarios():
    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT id, cedula, nombre, perfil
            FROM usuarios
            WHERE empresa_id = %s
              AND perfil IN (
                  'operador_bodegas',
                  'operador_logistica',
                  'controlador_bodegas',
                  'controlador_logistica',
                  'verificador_bodegas'
              )
            ORDER BY id DESC
        """, (session.get('empresa_id'),))
        usuarios_raw = cur.fetchall()
        usuarios = []
        for u in usuarios_raw:
            u_dict = dict(u)
            perfil_norm = _normalizar_perfil_wms_crud(u_dict.get('perfil'))
            if perfil_norm:
                u_dict['perfil'] = perfil_norm
            usuarios.append(u_dict)

        resp = jsonify(usuarios)
        resp.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        return resp
    except Exception as e:
        print(f"Error listando usuarios: {e}")
        return jsonify([])
    finally:
        if cur:
            cur.close()


@bp_bodegas.route('/api/bodegas/usuarios', methods=['POST'])
@login_required_custom
@controlador_bodegas_required
def crear_usuario():
    empresa_id = session.get('empresa_id')
    empresa_nombre = session.get('nombre_empresa', session.get('empresa', 'Empresa'))

    data = request.get_json(silent=True) or {}
    perfil = _normalizar_perfil_wms_crud(data.get('perfil'))

    if perfil not in ('operador_bodegas', 'controlador_bodegas', 'verificador_bodegas'):
        return jsonify({'status': 'error', 'message': 'Perfil no permitido desde este módulo.'})

    cedula = str(data.get('cedula') or '').strip()
    nombre = str(data.get('nombre') or '').strip()
    password = data.get('password')

    if not all([cedula, nombre, password, perfil]):
        return jsonify({'status': 'error', 'message': 'Faltan datos obligatorios'})

    hash_pw = bcrypt.generate_password_hash(password).decode('utf-8')

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

            # Bloqueo Pesimista sobre el conjunto de usuarios WMS del inquilino para blindar el límite de 8 (Ley 5)
            cur.execute("""
                SELECT id FROM usuarios
                WHERE empresa_id = %s
                  AND perfil IN (
                      'operador_bodegas',
                      'operador_logistica',
                      'controlador_bodegas',
                      'controlador_logistica',
                      'verificador_bodegas'
                  )
                FOR UPDATE
            """, (empresa_id,))
            total = len(cur.fetchall())
            if total >= 8:
                mysql.connection.rollback()
                return jsonify({
                    'status': 'error',
                    'message': 'Límite alcanzado: Su empresa ya cuenta con el máximo de 8 usuarios WMS permitidos en este módulo.'
                })

            cur.execute(
                "SELECT id FROM usuarios WHERE cedula = %s AND empresa_id = %s FOR UPDATE",
                (cedula, empresa_id)
            )
            if cur.fetchone():
                mysql.connection.rollback()
                return jsonify({'status': 'error', 'message': 'La cédula/usuario ya existe para esta empresa.'})

            # Vincular id_perfil oficial de la tabla perfiles para el modelo de Login BQA-ONE
            id_perfil = _resolver_id_perfil_wms(cur, empresa_id, perfil)

            if _usuarios_tiene_columna_empresa(cur):
                cur.execute("""
                    INSERT INTO usuarios (cedula, nombre, password, perfil, id_perfil, empresa_id, empresa)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                """, (cedula, nombre, hash_pw, perfil, id_perfil, empresa_id, empresa_nombre))
            else:
                cur.execute("""
                    INSERT INTO usuarios (cedula, nombre, password, perfil, id_perfil, empresa_id)
                    VALUES (%s, %s, %s, %s, %s, %s)
                """, (cedula, nombre, hash_pw, perfil, id_perfil, empresa_id))

            payload_audit = dict(data)
            payload_audit['perfil_estandarizado'] = perfil
            _registrar_auditoria_bodegas(
                cur,
                'CREAR_USUARIO_WMS',
                payload_audit,
                empresa_id_override=empresa_id,
                empresa_nombre_override=empresa_nombre
            )
            mysql.connection.commit()
            return jsonify({'status': 'success', 'message': 'Usuario creado correctamente.'})

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'status': 'error', 'message': str(e)})
        finally:
            if cur:
                cur.close()

    return jsonify({'status': 'error', 'message': 'Conflicto de concurrencia.'})


@bp_bodegas.route('/api/bodegas/usuarios/<int:id_user>', methods=['PUT'])
@login_required_custom
@controlador_bodegas_required
def editar_usuario_crud(id_user):
    data = request.get_json(silent=True) or {}
    empresa_id = session.get('empresa_id')

    nombre = str(data.get('nombre') or '').strip()
    perfil = _normalizar_perfil_wms_crud(data.get('perfil'))
    password = data.get('password')

    if perfil not in ('operador_bodegas', 'controlador_bodegas', 'verificador_bodegas'):
        return jsonify({'status': 'error', 'message': 'Perfil no permitido desde este módulo.'})

    if not nombre:
        return jsonify({'status': 'error', 'message': 'El nombre es obligatorio.'})

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            cur.execute("""
                SELECT id FROM usuarios
                WHERE id = %s
                  AND empresa_id = %s
                  AND perfil IN (
                      'operador_bodegas',
                      'operador_logistica',
                      'controlador_bodegas',
                      'controlador_logistica',
                      'verificador_bodegas'
                  )
                FOR UPDATE
            """, (id_user, empresa_id))
            if not cur.fetchone():
                mysql.connection.rollback()
                return jsonify({'status': 'error', 'message': 'Usuario WMS no encontrado en su empresa.'}), 404

            id_perfil = _resolver_id_perfil_wms(cur, empresa_id, perfil)

            if password:
                hash_pw = bcrypt.generate_password_hash(password).decode('utf-8')
                cur.execute("""
                    UPDATE usuarios
                    SET nombre = %s, perfil = %s, id_perfil = %s, password = %s
                    WHERE id = %s AND empresa_id = %s
                """, (nombre, perfil, id_perfil, hash_pw, id_user, empresa_id))
            else:
                cur.execute("""
                    UPDATE usuarios
                    SET nombre = %s, perfil = %s, id_perfil = %s
                    WHERE id = %s AND empresa_id = %s
                """, (nombre, perfil, id_perfil, id_user, empresa_id))

            payload_audit = {
                'id_usuario_afectado': id_user,
                'nombre': nombre,
                'perfil': perfil,
                'cambio_password': bool(password)
            }
            _registrar_auditoria_bodegas(cur, 'MODIFICAR_USUARIO_WMS', payload_audit, empresa_id_override=empresa_id)
            mysql.connection.commit()
            return jsonify({'status': 'success', 'message': 'Usuario actualizado correctamente.'})

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'status': 'error', 'message': str(e)})
        finally:
            if cur:
                cur.close()

    return jsonify({'status': 'error', 'message': 'Conflicto de concurrencia.'})


@bp_bodegas.route('/api/bodegas/usuarios/<int:id_user>', methods=['DELETE'])
@login_required_custom
@controlador_bodegas_required
def eliminar_usuario_crud(id_user):
    empresa_id = session.get('empresa_id')

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor()
            cur.execute("""
                SELECT id FROM usuarios
                WHERE id = %s
                  AND empresa_id = %s
                  AND perfil IN (
                      'operador_bodegas',
                      'operador_logistica',
                      'controlador_bodegas',
                      'controlador_logistica',
                      'verificador_bodegas'
                  )
                FOR UPDATE
            """, (id_user, empresa_id))
            if not cur.fetchone():
                mysql.connection.rollback()
                return jsonify({'status': 'error', 'message': 'Usuario WMS no encontrado en su empresa.'}), 404

            cur.execute("DELETE FROM usuarios WHERE id = %s AND empresa_id = %s", (id_user, empresa_id))

            _registrar_auditoria_bodegas(
                cur,
                'ELIMINAR_USUARIO_WMS',
                {'id_usuario_afectado': id_user},
                empresa_id_override=empresa_id
            )
            mysql.connection.commit()
            return jsonify({'status': 'success', 'message': 'Usuario eliminado del sistema.'})

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'status': 'error', 'message': str(e)})
        finally:
            if cur:
                cur.close()

    return jsonify({'status': 'error', 'message': 'Conflicto de concurrencia.'})


# ==============================================================================
# CABECERAS HTTP ANTI-CACHÉ TRANSACCIONAL EN RESPUESTAS DEL BLUEPRINT (LEY 5)
# ==============================================================================
@bp_bodegas.after_request
def aplicar_cabeceras_anticache_wms(response):
    """
    Garantiza cabeceras HTTP anti-caché en todas las lecturas JSON y vistas HTML
    de monitoreo en tiempo real del módulo Controlador de Bodegas WMS.
    """
    content_type = response.headers.get('Content-Type', '')
    if 'application/json' in content_type or 'text/html' in content_type:
        response.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        response.headers['Pragma'] = 'no-cache'
        response.headers['Expires'] = '0'
    return response
