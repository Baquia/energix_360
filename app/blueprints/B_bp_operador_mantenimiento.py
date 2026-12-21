# MÓDULO: MANTENIMIENTO | SUBMÓDULO: OPERADOR MANTENIMIENTO | CONDICIÓN: OBLIGATORIO | TIPO: 1

import os
import json
import time
import uuid
import base64
import MySQLdb.cursors
from flask import Blueprint, render_template, session, request, jsonify, current_app
from app import mysql
from app.utils import login_required_custom

bp_operador_mantenimiento = Blueprint('operador_mantenimiento', __name__)


# ==============================================================================
# CABECERAS ANTI-CACHÉ HTTP PARA RESPUESTAS EN LÍNEA / TIEMPO REAL
# ==============================================================================
@bp_operador_mantenimiento.after_request
def _aplicar_no_cache_operador(response):
    if request.path.startswith('/api/mantenimiento/'):
        response.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        response.headers['Pragma'] = 'no-cache'
        response.headers['Expires'] = '0'
    return response


# ==============================================================================
# UTILIDADES INTERNAS, CACHÉ DE PULSO (REGLA 2) Y AUDITORÍA ESTRICTA (REGLA 8)
# ==============================================================================
def _obtener_empresa_id_sesion():
    """
    Resolución unificada del identificador multi-tenant de la empresa en sesión,
    idéntica a la utilizada en B_bp_controlador_mantenimiento.py.
    """
    return str(session.get('empresa_id') or session.get('nit') or '').strip()


def _refrescar_snapshot_lectura():
    """
    Finaliza cualquier snapshot de lectura previo en la conexión reutilizada del pool
    (InnoDB REPEATABLE READ) para garantizar lectura en tiempo real de cambios recientes.
    """
    try:
        mysql.connection.commit()
    except Exception:
        pass


def _obtener_cache_pulso():
    """
    Almacén en current_app.config (PROHIBIDO variables global - Regla 2)
    para amortiguar ráfagas de consultas concurrentes de múltiples operadores.
    """
    cache = current_app.config.setdefault('BQA_MANT_OPER_PULSO_CACHE_V1', {})
    if len(cache) > 2000:
        ahora = time.monotonic()
        expiradas = [k for k, v in list(cache.items()) if (ahora - v.get('ts', 0)) > 15.0]
        for k in expiradas:
            cache.pop(k, None)
        if len(cache) > 2000:
            cache.clear()
    return cache


def _invalidar_pulso_operador(empresa_id, id_tecnico):
    if not empresa_id or not id_tecnico:
        return
    cache = current_app.config.get('BQA_MANT_OPER_PULSO_CACHE_V1')
    if isinstance(cache, dict):
        cache.pop(f"{empresa_id}:{id_tecnico}", None)


def _invalidar_pulso_controlador(empresa_id):
    """
    Invalida de inmediato la caché de pulso del Controlador de Mantenimiento en
    current_app.config cuando el operador inicia o finaliza una orden/PQR en campo,
    reflejando el cambio en línea en la consola del controlador.
    """
    if not empresa_id:
        return
    cache_ctrl = current_app.config.get('BQA_MANT_CTRL_PULSO_CACHE_V1')
    if isinstance(cache_ctrl, dict):
        cache_ctrl.pop(str(empresa_id), None)


def _asegurar_esquema_operador_mantenimiento():
    """
    Ejecuta la verificación de tablas, columnas de trazabilidad PQR e índices
    compuestos UNA SOLA VEZ por ciclo de vida del worker usando current_app.config,
    eliminando Metadata Locks en MySQL durante alta concurrencia.
    """
    if current_app.config.get('BQA_MANT_OPER_SCHEMA_READY_V2'):
        return

    cur = None
    try:
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

        cur.execute("""
            CREATE TABLE IF NOT EXISTS mantenimiento_inspecciones (
                id INT AUTO_INCREMENT PRIMARY KEY,
                id_empresa VARCHAR(50) NOT NULL,
                usuario_id VARCHAR(50) NOT NULL,
                id_local VARCHAR(100) NOT NULL,
                cliente VARCHAR(255),
                ubicacion VARCHAR(255),
                fecha_inspeccion DATETIME,
                encargado_nombre VARCHAR(255),
                firma_base64 VARCHAR(255),
                firma_operador_base64 VARCHAR(255),
                foto_encargado_base64 VARCHAR(255),
                latitud DECIMAL(10,8),
                longitud DECIMAL(11,8),
                id_pqr INT NULL,
                radicado_pqr VARCHAR(60) NULL,
                id_orden_maestra INT NULL,
                propiedad VARCHAR(40) NULL,
                id_cliente_empresa VARCHAR(60) NULL,
                cliente_empresa VARCHAR(255) NULL,
                nombre_activo VARCHAR(255) NULL,
                clase_activo VARCHAR(100) NULL,
                tipo_intervencion VARCHAR(40) NULL,
                detalle_pqr TEXT NULL,
                fecha_sincronizacion DATETIME DEFAULT CURRENT_TIMESTAMP,
                UNIQUE KEY unique_local_empresa (id_local, id_empresa),
                INDEX idx_mant_insp_emp_fecha (id_empresa, fecha_inspeccion),
                INDEX idx_mant_insp_emp_pqr (id_empresa, id_pqr),
                INDEX idx_mant_insp_emp_orden (id_empresa, id_orden_maestra)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        cur.execute("""
            CREATE TABLE IF NOT EXISTS mantenimiento_inspeccion_items (
                id INT AUTO_INCREMENT PRIMARY KEY,
                id_inspeccion INT NOT NULL,
                id_empresa VARCHAR(50) NOT NULL,
                nombre VARCHAR(255),
                hallazgo VARCHAR(100),
                observaciones TEXT,
                foto_base64 VARCHAR(255),
                INDEX idx_mant_items_emp_insp (id_empresa, id_inspeccion),
                FOREIGN KEY (id_inspeccion) REFERENCES mantenimiento_inspecciones(id) ON DELETE CASCADE
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """)

        migraciones_columnas = [
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN firma_operador_base64 VARCHAR(255) NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN latitud DECIMAL(10,8) NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN longitud DECIMAL(11,8) NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN id_pqr INT NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN radicado_pqr VARCHAR(60) NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN id_orden_maestra INT NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN propiedad VARCHAR(40) NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN id_cliente_empresa VARCHAR(60) NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN cliente_empresa VARCHAR(255) NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN nombre_activo VARCHAR(255) NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN clase_activo VARCHAR(100) NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN tipo_intervencion VARCHAR(40) NULL",
            "ALTER TABLE mantenimiento_inspecciones ADD COLUMN detalle_pqr TEXT NULL",
            "ALTER TABLE mantenimiento_inspeccion_items ADD COLUMN observaciones TEXT NULL"
        ]
        for ddl in migraciones_columnas:
            try:
                cur.execute(ddl)
            except Exception:
                pass

        migraciones_indices = [
            "CREATE INDEX idx_mant_insp_emp_fecha ON mantenimiento_inspecciones (id_empresa, fecha_inspeccion)",
            "CREATE INDEX idx_mant_insp_emp_pqr ON mantenimiento_inspecciones (id_empresa, id_pqr)",
            "CREATE INDEX idx_mant_insp_emp_orden ON mantenimiento_inspecciones (id_empresa, id_orden_maestra)",
            "CREATE INDEX idx_mant_items_emp_insp ON mantenimiento_inspeccion_items (id_empresa, id_inspeccion)",
            "CREATE INDEX idx_maestra_emp_tec_est ON maestra_gestion_activos (id_empresa, id_tecnico, estado)",
            "CREATE INDEX idx_pqrs_emp_tec_est ON pqrs_whatsapp_mantenimiento (id_empresa, id_tecnico_asignado, estado_pqr)"
        ]
        for idx_sql in migraciones_indices:
            try:
                cur.execute(idx_sql)
            except Exception:
                pass

        mysql.connection.commit()
        current_app.config['BQA_MANT_OPER_SCHEMA_READY_V2'] = True
    except Exception as e:
        try:
            mysql.connection.rollback()
        except Exception:
            pass
        current_app.logger.warning(f"Aviso en verificación inicial de esquema operador mantenimiento: {e}")
    finally:
        if cur:
            cur.close()


def _resolver_identidad_sesion(cur=None):
    """
    Extrae de forma segura empresa_id, usuario_id, nombre, empresa y cédula
    garantizando aislamiento multi-tenant (Regla 1 y Regla 8).
    """
    empresa_id = _obtener_empresa_id_sesion()
    uid = str(session.get('usuario_id') or session.get('id') or '').strip()
    usuario_nombre = str(session.get('nombre') or '').strip()
    empresa_nombre = str(session.get('empresa') or '').strip()
    cedula_usr = str(session.get('cedula') or '').strip()

    if cur is not None and empresa_id:
        if not uid and cedula_usr:
            cur.execute(
                "SELECT id, nombre, cedula FROM usuarios WHERE cedula = %s AND empresa_id = %s LIMIT 1",
                (cedula_usr, empresa_id)
            )
            row_u = cur.fetchone()
            if row_u:
                uid = str(row_u.get('id') or '')
                if not usuario_nombre:
                    usuario_nombre = str(row_u.get('nombre') or '')

        elif uid and (not cedula_usr or not usuario_nombre):
            cur.execute(
                "SELECT nombre, cedula FROM usuarios WHERE id = %s AND empresa_id = %s LIMIT 1",
                (uid, empresa_id)
            )
            row_u = cur.fetchone()
            if row_u:
                if not usuario_nombre:
                    usuario_nombre = str(row_u.get('nombre') or '')
                if not cedula_usr:
                    cedula_usr = str(row_u.get('cedula') or '')

        if not empresa_nombre:
            cur.execute(
                "SELECT nombre_comercial FROM empresas WHERE nit = %s LIMIT 1",
                (empresa_id,)
            )
            row_e = cur.fetchone()
            if row_e and row_e.get('nombre_comercial'):
                empresa_nombre = str(row_e['nombre_comercial'])

    return {
        'empresa_id': empresa_id,
        'usuario_id': uid,
        'empresa': empresa_nombre or 'Empresa BQA-ONE',
        'usuario': usuario_nombre or 'Operador Mantenimiento',
        'cedula': cedula_usr or (uid if uid else 'N/A')
    }


def _registrar_auditoria_operador(cur, ctx_id, accion, detalle_dict):
    """
    Cumplimiento estricto Regla 8: Esquema oficial registro_operaciones_bqa_one.
    Columnas permitidas: empresa, empresa_id, backend_emisor, backend, datos, usuario, cedula.
    """
    payload = {'accion': accion}
    payload.update(detalle_dict)
    cur.execute("""
        INSERT INTO registro_operaciones_bqa_one
        (empresa, empresa_id, backend_emisor, backend, datos, usuario, cedula)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
    """, (
        ctx_id['empresa'],
        ctx_id['empresa_id'],
        'B_bp_operador_mantenimiento.py',
        'operador_mantenimiento',
        json.dumps(payload, ensure_ascii=False, default=str),
        ctx_id['usuario'],
        ctx_id['cedula']
    ))


def _limpiar_sufijos_cliente(nombre_raw):
    texto = str(nombre_raw or '').strip()
    sufijos = (
        ' (PROPIO)',
        ' (TERCERO)',
        ' (TERCEROS)',
        ' (PROPIO EN COMODATO)',
        ' (TERCERO - COMODATO)'
    )
    upper_txt = texto.upper()
    for suf in sufijos:
        if upper_txt.endswith(suf):
            texto = texto[:len(texto) - len(suf)].strip()
            break
    return texto


def _formatear_identificacion_cliente(propiedad_raw, cliente_empresa_raw, empresa_operadora, cliente_manual=''):
    """
    Construye el nombre consolidado del cliente identificando explícitamente
    si corresponde a cliente PROPIO o TERCERO (incluyendo modalidad comodato).
    """
    prop = str(propiedad_raw or '').strip().upper()
    emp_op = _limpiar_sufijos_cliente(empresa_operadora) or 'Empresa Operadora'
    cli_emp = _limpiar_sufijos_cliente(cliente_empresa_raw)
    cli_man = _limpiar_sufijos_cliente(cliente_manual)

    if prop == 'PROPIO':
        base = emp_op
        return f"{base} (PROPIO)"
    if prop == 'PROPIO EN COMODATO':
        base = cli_emp or cli_man or 'Cliente Comodato'
        return f"{base} (TERCERO - COMODATO)"
    if prop in ('TERCEROS', 'TERCERO'):
        base = cli_emp or cli_man or 'Cliente Tercero'
        return f"{base} (TERCERO)"

    raw_str = str(cliente_manual or cliente_empresa_raw or '').strip()
    if '(PROPIO' in raw_str.upper() or '(TERCERO' in raw_str.upper():
        return raw_str
    if cli_man and cli_man.upper() == emp_op.upper():
        return f"{emp_op} (PROPIO)"
    return f"{cli_man or cli_emp or emp_op} (TERCERO)"


def _extraer_instrucciones_orden(descripcion_orden, mensaje_bot=''):
    desc = str(descripcion_orden or '').strip()
    if ' | Instrucción: ' in desc:
        return desc.split(' | Instrucción: ', 1)[1].strip()
    if mensaje_bot and desc.endswith(mensaje_bot):
        return ''
    return desc if not mensaje_bot else ''


def _limpiar_coordenada(valor, minimo, maximo):
    if valor in (None, ''):
        return None
    try:
        num = round(float(valor), 8)
        if minimo <= num <= maximo:
            return num
        return None
    except (ValueError, TypeError):
        return None


def _normalizar_fecha_sql(fecha_raw):
    if not fecha_raw:
        return time.strftime('%Y-%m-%d %H:%M:%S')
    texto = str(fecha_raw).strip().replace('T', ' ').replace('Z', '')
    if '.' in texto:
        texto = texto.split('.')[0]
    if '+' in texto:
        texto = texto.split('+')[0].strip()
    return texto[:19] if len(texto) >= 19 else time.strftime('%Y-%m-%d %H:%M:%S')


# ==============================================================================
# HELPER: GUARDADO FÍSICO DE IMÁGENES (FUERA DE TRANSACCIONES BD)
# ==============================================================================
def guardar_imagen_fisica(b64_string, subcarpeta):
    """
    Decodifica una cadena Base64 y la guarda como archivo físico en el servidor.
    Retorna la ruta relativa para ser almacenada en la base de datos (VARCHAR).
    """
    if not b64_string:
        return None
    texto = str(b64_string).strip()
    if texto.startswith('/static/'):
        return texto
    if ',' not in texto:
        return None
    try:
        header, encoded = texto.split(',', 1)
        ext = "png" if "png" in header.lower() else "jpg"
        filename = f"{uuid.uuid4().hex}.{ext}"

        upload_folder = os.path.join(current_app.static_folder, 'uploads', 'mantenimiento', subcarpeta)
        os.makedirs(upload_folder, exist_ok=True)

        filepath = os.path.join(upload_folder, filename)
        with open(filepath, "wb") as fh:
            fh.write(base64.b64decode(encoded))

        return f"/static/uploads/mantenimiento/{subcarpeta}/{filename}"
    except Exception as e:
        current_app.logger.error(f"Error guardando imagen física ({subcarpeta}): {e}")
        return None


# ==============================================================================
# VISTA PRINCIPAL (TERMINAL PWA OPERADOR EN CAMPO)
# ==============================================================================
@bp_operador_mantenimiento.route('/B_operador_mantenimiento.html')
@login_required_custom
def vista_operador():
    """
    Renderiza la PWA Offline-First para ejecución de PQRs e inspecciones técnicas.
    """
    _asegurar_esquema_operador_mantenimiento()
    _refrescar_snapshot_lectura()

    cur = None
    try:
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        ctx = _resolver_identidad_sesion(cur)
        mysql.connection.commit()
    except Exception:
        ctx = _resolver_identidad_sesion(None)
    finally:
        if cur:
            cur.close()

    return render_template(
        'B_operador_mantenimiento.html',
        usuario=ctx['usuario'],
        empresa=ctx['empresa'],
        nit=ctx['empresa_id'],
        operador_uid=ctx['usuario_id']
    )


# ==============================================================================
# API 1: PULSO ULTRALIGERO DE ALTA CONCURRENCIA (NOTIFICACIÓN ESTILO WHATSAPP)
# ==============================================================================
@bp_operador_mantenimiento.route('/api/mantenimiento/operador/pulso_pqrs', methods=['GET'])
@login_required_custom
def pulso_pqrs_operador():
    """
    Endpoint de mínimo costo para múltiples operadores simultáneos.
    Utiliza caché de corta vida (2.0s) en current_app.config + consulta escalar
    indexada con lectura fresca InnoDB para detectar cambios al instante.
    """
    _asegurar_esquema_operador_mantenimiento()

    empresa_id = _obtener_empresa_id_sesion()
    uid = str(session.get('usuario_id') or session.get('id') or '').strip()

    if not empresa_id:
        return jsonify({'error': 'Sesión de empresa inválida.'}), 401

    cache_pulso = _obtener_cache_pulso()
    cache_key = f"{empresa_id}:{uid}" if uid else None
    ahora = time.monotonic()

    if cache_key and cache_key in cache_pulso:
        entrada = cache_pulso[cache_key]
        if (ahora - entrada.get('ts', 0)) < 2.0:
            return jsonify(entrada['payload'])

    _refrescar_snapshot_lectura()
    cur = None
    try:
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        if not uid:
            ctx = _resolver_identidad_sesion(cur)
            uid = ctx['usuario_id']
            cache_key = f"{empresa_id}:{uid}" if uid else None

        if not uid:
            mysql.connection.commit()
            return jsonify({
                'status': 'ok',
                'version': '0:0:0:0',
                'total_activas': 0,
                'nuevas_asignadas': 0
            })

        cur.execute("""
            SELECT
                COUNT(*) AS total_activas,
                COALESCE(SUM(CASE WHEN estado = 'ASIGNADO' THEN 1 ELSE 0 END), 0) AS nuevas_asignadas,
                COALESCE(MAX(id), 0) AS max_orden_id,
                COALESCE(BIT_XOR(CRC32(CONCAT_WS('|',
                    id,
                    estado,
                    COALESCE(id_pqr, 0),
                    COALESCE(tipo_intervencion, ''),
                    COALESCE(descripcion_intervencion, '')
                ))), 0) AS firma_cambios
            FROM maestra_gestion_activos
            WHERE id_empresa = %s
              AND id_tecnico = %s
              AND estado IN ('ASIGNADO', 'EN_PROCESO')
        """, (empresa_id, uid))
        row = cur.fetchone() or {}
        mysql.connection.commit()

        total_activas = int(row.get('total_activas') or 0)
        nuevas_asignadas = int(row.get('nuevas_asignadas') or 0)
        max_orden_id = int(row.get('max_orden_id') or 0)
        firma_cambios = int(row.get('firma_cambios') or 0)

        payload = {
            'status': 'ok',
            'version': f"{total_activas}:{nuevas_asignadas}:{max_orden_id}:{firma_cambios}",
            'total_activas': total_activas,
            'nuevas_asignadas': nuevas_asignadas
        }

        if cache_key:
            cache_pulso[cache_key] = {'ts': ahora, 'payload': payload}

        return jsonify(payload)
    except Exception as e:
        return jsonify({'error': str(e)}), 500
    finally:
        if cur:
            cur.close()


# ==============================================================================
# API 2: BANDEJA COMPLETA DE PQRS Y ÓRDENES ASIGNADAS AL OPERADOR
# ==============================================================================
@bp_operador_mantenimiento.route('/api/mantenimiento/operador/mis_pqrs', methods=['GET'])
@login_required_custom
def listar_mis_pqrs_operador():
    """
    Se invoca cuando el pulso detecta un cambio de versión o al abrir la bandeja.
    Retorna con lectura fresca las órdenes y PQRs asignados exclusivamente al
    operador autenticado dentro de su empresa.
    """
    _asegurar_esquema_operador_mantenimiento()
    _refrescar_snapshot_lectura()

    cur = None
    try:
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        ctx = _resolver_identidad_sesion(cur)
        empresa_id = ctx['empresa_id']
        uid = ctx['usuario_id']

        if not empresa_id or not uid:
            mysql.connection.commit()
            return jsonify({'status': 'ok', 'version': '0:0:0:0', 'asignaciones': []})

        cur.execute("""
            SELECT
                m.id AS id_orden_maestra,
                m.id_pqr,
                m.id_activo,
                m.propiedad,
                m.id_cliente_empresa,
                m.cliente_empresa,
                m.empresa AS empresa_orden,
                m.clase AS clase_activo,
                m.ubicacion,
                UPPER(m.nombre) AS nombre_activo,
                m.tipo_intervencion,
                m.descripcion_intervencion,
                m.estado AS estado_orden,
                DATE_FORMAT(m.fecha_registro, '%%Y-%%m-%%d %%H:%%i') AS fecha_orden,
                p.radicado_pqr,
                p.tipo_pqr,
                p.telefono_whatsapp,
                p.nombre_reportante,
                p.mensaje_bot,
                p.estado_pqr,
                DATE_FORMAT(COALESCE(p.fecha_asignacion, m.fecha_registro), '%%Y-%%m-%%d %%H:%%i') AS fecha_asignacion,
                a.codigo_interno
            FROM maestra_gestion_activos m
            LEFT JOIN pqrs_whatsapp_mantenimiento p
              ON p.id = m.id_pqr AND p.id_empresa = m.id_empresa
            LEFT JOIN activos_cliente_empresa a
              ON a.id = m.id_activo AND a.id_empresa = m.id_empresa
            WHERE m.id_empresa = %s
              AND m.id_tecnico = %s
              AND m.estado IN ('ASIGNADO', 'EN_PROCESO')
            ORDER BY
                CASE WHEN m.estado = 'ASIGNADO' THEN 0 ELSE 1 END ASC,
                m.id DESC
        """, (empresa_id, uid))
        filas = cur.fetchall() or []

        cur.execute("""
            SELECT
                COUNT(*) AS total_activas,
                COALESCE(SUM(CASE WHEN estado = 'ASIGNADO' THEN 1 ELSE 0 END), 0) AS nuevas_asignadas,
                COALESCE(MAX(id), 0) AS max_orden_id,
                COALESCE(BIT_XOR(CRC32(CONCAT_WS('|',
                    id,
                    estado,
                    COALESCE(id_pqr, 0),
                    COALESCE(tipo_intervencion, ''),
                    COALESCE(descripcion_intervencion, '')
                ))), 0) AS firma_cambios
            FROM maestra_gestion_activos
            WHERE id_empresa = %s
              AND id_tecnico = %s
              AND estado IN ('ASIGNADO', 'EN_PROCESO')
        """, (empresa_id, uid))
        v_row = cur.fetchone() or {}
        mysql.connection.commit()

        version_actual = (
            f"{int(v_row.get('total_activas') or 0)}:"
            f"{int(v_row.get('nuevas_asignadas') or 0)}:"
            f"{int(v_row.get('max_orden_id') or 0)}:"
            f"{int(v_row.get('firma_cambios') or 0)}"
        )

        asignaciones = []
        for f in filas:
            prop = str(f.get('propiedad') or 'PROPIO').strip().upper()
            emp_base = f.get('empresa_orden') or ctx['empresa']
            cli_identificado = _formatear_identificacion_cliente(
                prop,
                f.get('cliente_empresa'),
                emp_base
            )
            mensaje_bot = str(f.get('mensaje_bot') or '').strip()
            instrucciones = _extraer_instrucciones_orden(f.get('descripcion_intervencion'), mensaje_bot)
            radicado = f.get('radicado_pqr') or f"ORD-MANT-{f['id_orden_maestra']}"

            if prop == 'PROPIO':
                tipo_cliente_etiqueta = 'PROPIO'
                nombre_cliente_puro = emp_base
            elif prop == 'PROPIO EN COMODATO':
                tipo_cliente_etiqueta = 'TERCERO (COMODATO)'
                nombre_cliente_puro = f.get('cliente_empresa') or 'Cliente Comodato'
            else:
                tipo_cliente_etiqueta = 'TERCERO'
                nombre_cliente_puro = f.get('cliente_empresa') or 'Cliente Tercero'

            asignaciones.append({
                'id_orden_maestra': int(f['id_orden_maestra']),
                'id_pqr': int(f['id_pqr']) if f.get('id_pqr') else None,
                'es_pqr': bool(f.get('id_pqr')),
                'radicado_pqr': radicado,
                'tipo_pqr': f.get('tipo_pqr') or 'MANTENIMIENTO_DIRECTO',
                'telefono_whatsapp': f.get('telefono_whatsapp') or '',
                'nombre_reportante': f.get('nombre_reportante') or '',
                'mensaje_pqr': mensaje_bot or str(f.get('descripcion_intervencion') or ''),
                'instrucciones_controlador': instrucciones,
                'descripcion_orden': f.get('descripcion_intervencion') or '',
                'propiedad': prop,
                'tipo_cliente_etiqueta': tipo_cliente_etiqueta,
                'id_cliente_empresa': f.get('id_cliente_empresa') or '',
                'cliente_empresa': nombre_cliente_puro,
                'cliente_identificado': cli_identificado,
                'ubicacion': f.get('ubicacion') or '',
                'id_activo': int(f['id_activo']) if f.get('id_activo') else None,
                'codigo_interno': f.get('codigo_interno') or '',
                'clase_activo': f.get('clase_activo') or 'EQUIPO',
                'nombre_activo': str(f.get('nombre_activo') or '').upper(),
                'tipo_intervencion': f.get('tipo_intervencion') or 'CORRECTIVA',
                'estado_orden': f.get('estado_orden') or 'ASIGNADO',
                'estado_pqr': f.get('estado_pqr') or f.get('estado_orden') or 'ASIGNADO',
                'fecha_asignacion': f.get('fecha_asignacion') or f.get('fecha_orden') or ''
            })

        _obtener_cache_pulso()[f"{empresa_id}:{uid}"] = {
            'ts': time.monotonic(),
            'payload': {
                'status': 'ok',
                'version': version_actual,
                'total_activas': int(v_row.get('total_activas') or 0),
                'nuevas_asignadas': int(v_row.get('nuevas_asignadas') or 0)
            }
        }

        return jsonify({
            'status': 'ok',
            'version': version_actual,
            'asignaciones': asignaciones
        })
    except Exception as e:
        return jsonify({'error': str(e)}), 500
    finally:
        if cur:
            cur.close()


# ==============================================================================
# API 3: INICIAR EJECUCIÓN DE PQR EN CAMPO (BLOQUEO PESIMISTA + REINTENTOS)
# ==============================================================================
@bp_operador_mantenimiento.route('/api/mantenimiento/operador/iniciar_pqr', methods=['POST'])
@login_required_custom
def iniciar_ejecucion_pqr():
    """
    Marca la orden en maestra_gestion_activos como EN_PROCESO y el radicado en
    pqrs_whatsapp_mantenimiento como EN_EJECUCION al iniciar la atención,
    notificando el cambio en tiempo real al Controlador de Mantenimiento.
    """
    _asegurar_esquema_operador_mantenimiento()

    data = request.get_json(silent=True) or {}
    id_orden_raw = str(data.get('id_orden_maestra') or '').strip()

    if not id_orden_raw.isdigit():
        return jsonify({'error': 'Identificador de orden inválido.'}), 400

    id_orden = int(id_orden_raw)

    for intento in range(3):
        cur = None
        try:
            _refrescar_snapshot_lectura()
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            ctx = _resolver_identidad_sesion(cur)
            empresa_id = ctx['empresa_id']
            uid = ctx['usuario_id']

            if not empresa_id or not uid:
                mysql.connection.rollback()
                return jsonify({'error': 'Sesión inválida.'}), 401

            cur.execute("""
                SELECT id, id_pqr, nombre, propiedad, cliente_empresa, estado
                FROM maestra_gestion_activos
                WHERE id = %s AND id_empresa = %s AND id_tecnico = %s
                FOR UPDATE
            """, (id_orden, empresa_id, uid))
            orden_row = cur.fetchone()

            if not orden_row:
                mysql.connection.rollback()
                return jsonify({'error': 'La orden no existe o fue reasignada a otro técnico.'}), 404

            if orden_row['estado'] == 'EJECUTADO':
                mysql.connection.rollback()
                return jsonify({'status': 'ok', 'estado_orden': 'EJECUTADO', 'message': 'La orden ya figura ejecutada.'})

            radicado_audit = None
            if orden_row.get('id_pqr'):
                cur.execute("""
                    SELECT id, radicado_pqr, estado_pqr
                    FROM pqrs_whatsapp_mantenimiento
                    WHERE id = %s AND id_empresa = %s
                    FOR UPDATE
                """, (orden_row['id_pqr'], empresa_id))
                pqr_row = cur.fetchone()
                if pqr_row:
                    radicado_audit = pqr_row.get('radicado_pqr')
                    if pqr_row.get('estado_pqr') != 'RESUELTO':
                        cur.execute("""
                            UPDATE pqrs_whatsapp_mantenimiento
                            SET estado_pqr = 'EN_EJECUCION'
                            WHERE id = %s AND id_empresa = %s
                        """, (orden_row['id_pqr'], empresa_id))

            if orden_row['estado'] != 'EN_PROCESO':
                cur.execute("""
                    UPDATE maestra_gestion_activos
                    SET estado = 'EN_PROCESO'
                    WHERE id = %s AND id_empresa = %s AND id_tecnico = %s
                """, (id_orden, empresa_id, uid))

            _registrar_auditoria_operador(cur, ctx, 'INICIAR_EJECUCION_PQR_CAMPO', {
                'id_orden_maestra': id_orden,
                'id_pqr': orden_row.get('id_pqr'),
                'radicado_pqr': radicado_audit or f"ORD-MANT-{id_orden}",
                'activo': orden_row.get('nombre'),
                'propiedad': orden_row.get('propiedad'),
                'cliente_empresa': orden_row.get('cliente_empresa')
            })

            mysql.connection.commit()
            _invalidar_pulso_operador(empresa_id, uid)
            _invalidar_pulso_controlador(empresa_id)

            return jsonify({
                'status': 'ok',
                'estado_orden': 'EN_PROCESO',
                'message': 'Orden marcada en ejecución.'
            })

        except Exception as e:
            if cur:
                try:
                    mysql.connection.rollback()
                except Exception:
                    pass
            err_txt = str(e).lower()
            if ("deadlock" in err_txt or "lock wait timeout" in err_txt) and intento < 2:
                time.sleep(0.35 * (intento + 1))
                continue
            return jsonify({'error': f'Error al iniciar ejecución: {str(e)}'}), 500
        finally:
            if cur:
                cur.close()


# ==============================================================================
# API 4: SINCRONIZACIÓN DE INSPECCIONES Y CIERRE DE PQR (ALTA CONCURRENCIA)
# ==============================================================================
@bp_operador_mantenimiento.route('/api/mantenimiento/sincronizar_inspeccion', methods=['POST'])
@login_required_custom
def sincronizar_inspeccion():
    """
    Recibe el payload JSON desde la PWA (IndexedDB), escribe las imágenes en disco
    fuera de la transacción SQL para no retener bloqueos InnoDB, consolida la
    identificación del cliente (PROPIO o TERCERO), registra el acta, cierra el PQR
    y la orden en maestra_gestion_activos e invalida el pulso del Controlador para
    visualización inmediata en línea.
    """
    _asegurar_esquema_operador_mantenimiento()

    empresa_id_ses = _obtener_empresa_id_sesion()
    if not empresa_id_ses:
        return jsonify({'error': 'Sesión multi-empresa no válida.'}), 401

    data = request.get_json(silent=True)
    if not data:
        return jsonify({'error': 'Payload vacío.'}), 400

    id_local = str(data.get('id_local') or '').strip()
    cliente_raw = str(data.get('cliente') or '').strip()
    ubicacion_raw = str(data.get('ubicacion') or '').strip()
    fecha_sql = _normalizar_fecha_sql(data.get('fecha'))
    encargado_nombre = str(data.get('encargado_nombre') or '').strip()
    latitud = _limpiar_coordenada(data.get('latitud'), -90.0, 90.0)
    longitud = _limpiar_coordenada(data.get('longitud'), -180.0, 180.0)

    id_orden_raw = str(data.get('id_orden_maestra') or '').strip()
    id_pqr_raw = str(data.get('id_pqr') or '').strip()
    id_orden_maestra = int(id_orden_raw) if id_orden_raw.isdigit() else None
    id_pqr_payload = int(id_pqr_raw) if id_pqr_raw.isdigit() else None

    radicado_payload = str(data.get('radicado_pqr') or '').strip() or None
    propiedad_payload = str(data.get('propiedad') or '').strip().upper() or None
    id_cli_payload = str(data.get('id_cliente_empresa') or '').strip() or None
    nom_cli_payload = str(data.get('cliente_empresa') or '').strip() or None
    nombre_act_payload = str(data.get('nombre_activo') or '').strip().upper() or None
    clase_act_payload = str(data.get('clase_activo') or '').strip().upper() or None
    tipo_int_payload = str(data.get('tipo_intervencion') or '').strip().upper() or None
    detalle_pqr_payload = str(data.get('detalle_pqr') or '').strip() or None

    items = data.get('items') if isinstance(data.get('items'), list) else []

    if not id_local or (not cliente_raw and not id_orden_maestra):
        return jsonify({'error': 'Faltan datos obligatorios (id_local, cliente).'}), 400

    # Pre-chequeo rápido de idempotencia con snapshot fresco antes de escribir en disco
    _refrescar_snapshot_lectura()
    cur_pre = None
    try:
        cur_pre = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur_pre.execute(
            "SELECT id FROM mantenimiento_inspecciones WHERE id_local = %s AND id_empresa = %s LIMIT 1",
            (id_local, empresa_id_ses)
        )
        existente_previo = cur_pre.fetchone()
        mysql.connection.commit()
        if existente_previo:
            return jsonify({
                'status': 'ok',
                'id_inspeccion': existente_previo['id'],
                'message': 'Inspección ya estaba sincronizada.'
            })
    finally:
        if cur_pre:
            cur_pre.close()

    # Escritura física en disco FUERA de la transacción para minimizar tiempos de bloqueo SQL
    firma_ruta = guardar_imagen_fisica(data.get('firma_base64'), 'firmas')
    firma_oper_ruta = guardar_imagen_fisica(data.get('firma_operador_base64'), 'firmas')
    foto_encargado_ruta = guardar_imagen_fisica(data.get('foto_encargado_base64'), 'actas')

    items_preparados = []
    for item in items:
        if not isinstance(item, dict):
            continue
        foto_item_ruta = guardar_imagen_fisica(item.get('foto_base64'), 'items')
        items_preparados.append({
            'nombre': str(item.get('nombre') or '').strip()[:255],
            'hallazgo': str(item.get('hallazgo') or '').strip()[:100],
            'observaciones': str(item.get('observaciones') or '').strip() or None,
            'foto_ruta': foto_item_ruta
        })

    for intento in range(3):
        cur = None
        try:
            _refrescar_snapshot_lectura()
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            ctx = _resolver_identidad_sesion(cur)
            empresa_id = ctx['empresa_id']
            uid = ctx['usuario_id'] or str(session.get('usuario_id') or 'OPERADOR')

            # 1. Control estricto de Idempotencia con Bloqueo Pesimista (Regla 5)
            cur.execute("""
                SELECT id FROM mantenimiento_inspecciones
                WHERE id_local = %s AND id_empresa = %s
                FOR UPDATE
            """, (id_local, empresa_id))
            registro_existente = cur.fetchone()
            if registro_existente:
                mysql.connection.commit()
                return jsonify({
                    'status': 'ok',
                    'id_inspeccion': registro_existente['id'],
                    'message': 'Inspección ya estaba sincronizada.'
                })

            # 2. Resolución autoritativa de metadatos si proviene de Orden / PQR
            id_pqr_final = id_pqr_payload
            radicado_final = radicado_payload
            propiedad_final = propiedad_payload
            id_cli_final = id_cli_payload
            nom_cli_final = nom_cli_payload
            nombre_act_final = nombre_act_payload
            clase_act_final = clase_act_payload
            tipo_int_final = tipo_int_payload
            detalle_pqr_final = detalle_pqr_payload
            ubicacion_final = ubicacion_raw
            orden_bloqueada = None
            id_tecnico_orden = uid

            if id_orden_maestra:
                cur.execute("""
                    SELECT *
                    FROM maestra_gestion_activos
                    WHERE id = %s AND id_empresa = %s
                    FOR UPDATE
                """, (id_orden_maestra, empresa_id))
                orden_bloqueada = cur.fetchone()
                if orden_bloqueada:
                    id_pqr_final = orden_bloqueada.get('id_pqr') or id_pqr_final
                    propiedad_final = orden_bloqueada.get('propiedad') or propiedad_final
                    id_cli_final = orden_bloqueada.get('id_cliente_empresa') or id_cli_final
                    nom_cli_final = orden_bloqueada.get('cliente_empresa') or nom_cli_final
                    nombre_act_final = str(orden_bloqueada.get('nombre') or nombre_act_final or '').upper() or None
                    clase_act_final = orden_bloqueada.get('clase') or clase_act_final
                    tipo_int_final = orden_bloqueada.get('tipo_intervencion') or tipo_int_final
                    ubicacion_final = orden_bloqueada.get('ubicacion') or ubicacion_final
                    if orden_bloqueada.get('id_tecnico'):
                        id_tecnico_orden = str(orden_bloqueada['id_tecnico'])
                    if not detalle_pqr_final:
                        detalle_pqr_final = orden_bloqueada.get('descripcion_intervencion')

            if id_pqr_final:
                cur.execute("""
                    SELECT id, radicado_pqr, mensaje_bot, propiedad, id_cliente_empresa,
                           cliente_empresa, ubicacion, UPPER(nombre_activo) AS nombre_activo,
                           clase_activo, id_tecnico_asignado
                    FROM pqrs_whatsapp_mantenimiento
                    WHERE id = %s AND id_empresa = %s
                    FOR UPDATE
                """, (id_pqr_final, empresa_id))
                pqr_bloqueado = cur.fetchone()
                if pqr_bloqueado:
                    radicado_final = pqr_bloqueado.get('radicado_pqr') or radicado_final
                    propiedad_final = propiedad_final or pqr_bloqueado.get('propiedad')
                    id_cli_final = id_cli_final or pqr_bloqueado.get('id_cliente_empresa')
                    nom_cli_final = nom_cli_final or pqr_bloqueado.get('cliente_empresa')
                    nombre_act_final = nombre_act_final or pqr_bloqueado.get('nombre_activo')
                    clase_act_final = clase_act_final or pqr_bloqueado.get('clase_activo')
                    ubicacion_final = ubicacion_final or pqr_bloqueado.get('ubicacion') or ''
                    if not detalle_pqr_final:
                        detalle_pqr_final = pqr_bloqueado.get('mensaje_bot')
                    if pqr_bloqueado.get('id_tecnico_asignado'):
                        id_tecnico_orden = str(pqr_bloqueado['id_tecnico_asignado'])
            elif id_orden_maestra and not radicado_final:
                radicado_final = f"ORD-MANT-{id_orden_maestra}"

            if not propiedad_final:
                propiedad_final = 'PROPIO' if '(PROPIO)' in cliente_raw.upper() else 'TERCEROS'

            if propiedad_final == 'PROPIO' and not nom_cli_final:
                nom_cli_final = ctx['empresa']
            elif propiedad_final != 'PROPIO' and not nom_cli_final:
                nom_cli_final = _limpiar_sufijos_cliente(cliente_raw)

            cliente_consolidado = _formatear_identificacion_cliente(
                propiedad_final,
                nom_cli_final,
                ctx['empresa'],
                cliente_raw
            )

            # 3. Inserción de la Cabecera del Informe con Trazabilidad de PQR y Propiedad
            cur.execute("""
                INSERT INTO mantenimiento_inspecciones (
                    id_empresa, usuario_id, id_local, cliente, ubicacion, fecha_inspeccion,
                    encargado_nombre, firma_base64, firma_operador_base64, foto_encargado_base64,
                    latitud, longitud, id_pqr, radicado_pqr, id_orden_maestra, propiedad,
                    id_cliente_empresa, cliente_empresa, nombre_activo, clase_activo,
                    tipo_intervencion, detalle_pqr
                ) VALUES (
                    %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s,
                    %s, %s
                )
            """, (
                empresa_id, uid, id_local, cliente_consolidado, ubicacion_final, fecha_sql,
                encargado_nombre, firma_ruta, firma_oper_ruta, foto_encargado_ruta,
                latitud, longitud, id_pqr_final, radicado_final, id_orden_maestra, propiedad_final,
                id_cli_final, nom_cli_final, nombre_act_final, clase_act_final,
                tipo_int_final, detalle_pqr_final
            ))
            inspeccion_id = cur.lastrowid

            # 4. Inserción Masiva (Batch) de los Ítems del Informe
            if items_preparados:
                valores_batch = [
                    (
                        inspeccion_id,
                        empresa_id,
                        it['nombre'],
                        it['hallazgo'],
                        it['observaciones'],
                        it['foto_ruta']
                    )
                    for it in items_preparados
                ]
                cur.executemany("""
                    INSERT INTO mantenimiento_inspeccion_items
                    (id_inspeccion, id_empresa, nombre, hallazgo, observaciones, foto_base64)
                    VALUES (%s, %s, %s, %s, %s, %s)
                """, valores_batch)

            # 5. Cierre Transaccional de la Orden en Maestra y del Radicado PQR
            if orden_bloqueada:
                nota_cierre = f"Ejecutado en campo (Reporte #{inspeccion_id}, {len(items_preparados)} ítem(s), Recibió: {encargado_nombre or 'N/A'})"
                desc_actual = str(orden_bloqueada.get('descripcion_intervencion') or '').strip()
                nueva_desc = f"{desc_actual} | {nota_cierre}" if desc_actual and f"Reporte #{inspeccion_id}" not in desc_actual else (desc_actual or nota_cierre)

                cur.execute("""
                    UPDATE maestra_gestion_activos
                    SET estado = 'EJECUTADO',
                        fecha_ejecucion = COALESCE(fecha_ejecucion, NOW()),
                        descripcion_intervencion = %s
                    WHERE id = %s AND id_empresa = %s
                """, (nueva_desc, id_orden_maestra, empresa_id))

            if id_pqr_final:
                cur.execute("""
                    UPDATE pqrs_whatsapp_mantenimiento
                    SET estado_pqr = 'RESUELTO',
                        fecha_cierre = COALESCE(fecha_cierre, NOW())
                    WHERE id = %s AND id_empresa = %s
                """, (id_pqr_final, empresa_id))

            # 6. Auditoría Oficial BQA-ONE (Regla 8 Estricta)
            _registrar_auditoria_operador(cur, ctx, 'SINCRONIZAR_INSPECCION_Y_EJECUCION_PQR', {
                'id_inspeccion': inspeccion_id,
                'id_local': id_local,
                'id_orden_maestra': id_orden_maestra,
                'id_pqr': id_pqr_final,
                'radicado_pqr': radicado_final,
                'propiedad': propiedad_final,
                'cliente': cliente_consolidado,
                'nombre_activo': nombre_act_final,
                'tipo_intervencion': tipo_int_final,
                'ubicacion': ubicacion_final,
                'encargado_nombre': encargado_nombre,
                'total_items': len(items_preparados),
                'latitud': latitud,
                'longitud': longitud
            })

            mysql.connection.commit()
            _invalidar_pulso_operador(empresa_id, uid)
            if id_tecnico_orden and id_tecnico_orden != uid:
                _invalidar_pulso_operador(empresa_id, id_tecnico_orden)
            _invalidar_pulso_controlador(empresa_id)

            return jsonify({
                'status': 'ok',
                'id_inspeccion': inspeccion_id,
                'radicado_pqr': radicado_final,
                'message': 'Sincronización exitosa.'
            })

        except Exception as e:
            if cur:
                try:
                    mysql.connection.rollback()
                except Exception:
                    pass
            err_txt = str(e).lower()
            if ("deadlock" in err_txt or "lock wait timeout" in err_txt) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            return jsonify({'error': str(e)}), 500
        finally:
            if cur:
                cur.close()