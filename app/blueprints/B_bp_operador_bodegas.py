# MÓDULO: WMS | SUBMÓDULO: OPERADOR_BODEGAS | CONDICIÓN: OPCIONAL | TIPO: 2
# app/blueprints/B_bp_operador_bodegas.py
import json
import time
from functools import wraps

import MySQLdb
import MySQLdb.cursors
from flask import Blueprint, render_template, session, redirect, url_for, flash, request, jsonify

from app import mysql, bcrypt
from app.utils import (
    login_required_custom,
    empresa_tiene_paquete_activo,
    admin_operaciones_tiene_controlador,
    parsear_json_lista,
    normalizar_clave_controlador
)

bp_oper_bodegas = Blueprint('oper_bodegas', __name__)


# ==============================================================================
# MIDDLEWARE DE AUTORIZACIÓN MULTICAPA WMS (PAQUETE PLUG & PLAY + ROL OPERATIVO)
# ==============================================================================
def _es_solicitud_api_oper_wms():
    return (
        request.path.startswith('/api/')
        or request.method in ('POST', 'PUT', 'DELETE')
        or request.is_json
        or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
    )


def operador_bodegas_required(f):
    """
    Valida en dos capas:
    1. Que el inquilino tenga activo el paquete SaaS 'WMS' (con bypass corporativo 901811727).
    2. Que el perfil en sesión esté autorizado para operar en piso WMS:
       - operador_bodegas / operador_logistica
       - controlador_bodegas / controlador_logistica / admin_general
       - administrador_operaciones ÚNICAMENTE si posee el switch granular 'controlador_bodegas'
       - perfiles corporativos autorizados del Super-Tenant 901811727.
    """
    @wraps(f)
    def decorated_function(*args, **kwargs):
        if not empresa_tiene_paquete_activo('WMS'):
            msg_pkg = 'Acceso denegado: Su empresa no tiene activo el paquete WMS.'
            if _es_solicitud_api_oper_wms():
                return jsonify({'status': 'error', 'error': msg_pkg, 'message': msg_pkg}), 403
            flash(msg_pkg, 'danger')
            return redirect(url_for('panel_principal'))

        empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()
        tipo_empresa = str(session.get('tipo_empresa') or '').strip().lower()
        perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()

        autorizado = False
        if empresa_id == '901811727' or 'webmaster' in tipo_empresa:
            if perfil in (
                'gerente_bqa',
                'webmaster',
                'webmaster_admin',
                'webmaster_baqone',
                'admin_general',
                'controlador_bodegas',
                'controlador_logistica',
                'operador_bodegas',
                'operador_logistica'
            ):
                autorizado = True

        if perfil in (
            'operador_bodegas',
            'operador_logistica',
            'controlador_bodegas',
            'controlador_logistica',
            'admin_general'
        ):
            autorizado = True
        elif perfil == 'administrador_operaciones' and admin_operaciones_tiene_controlador('controlador_bodegas'):
            autorizado = True

        if not autorizado:
            msg_rol = 'Acceso denegado: No tiene permisos operativos para acceder al módulo Operador de Bodegas (WMS).'
            if _es_solicitud_api_oper_wms():
                return jsonify({'status': 'error', 'error': msg_rol, 'message': msg_rol}), 403
            flash(msg_rol, 'danger')
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('retorno_hub_universal'))

        return f(*args, **kwargs)
    return decorated_function


# ==============================================================================
# HELPERS TRANSACCIONALES: AUDITORÍA LEY 8 Y HEARTBEAT CON RETRY/BACKOFF LEY 5
# ==============================================================================
def _es_error_concurrencia_mysql(exc):
    if isinstance(exc, MySQLdb.OperationalError) and exc.args and exc.args[0] in (1213, 1205):
        return True
    txt = str(exc).lower()
    return ('deadlock' in txt) or ('lock wait timeout' in txt)


def _registrar_auditoria_oper_wms(cur, accion, datos_raw, empresa_id):
    """
    Registra atómicamente cada mutación en registro_operaciones_bqa_one (Ley 8),
    resolviendo usuario, cédula o empresa desde BD si faltaran en sesión y
    enmascarando cualquier credencial sensible.
    """
    datos_limpios = {}
    if isinstance(datos_raw, dict):
        for k, v in datos_raw.items():
            k_low = str(k).lower()
            if k_low in ('password', 'clave', 'usuario_password'):
                datos_limpios[k] = '***PROTEGIDO***'
            elif isinstance(v, str) and (v.startswith('data:image') or len(v) > 4000):
                continue
            else:
                datos_limpios[k] = v
    else:
        datos_limpios['raw'] = str(datos_raw)

    datos_limpios['accion'] = accion
    payload = json.dumps(datos_limpios, ensure_ascii=False, default=str)

    emp_id_str = str(empresa_id or session.get('empresa_id') or session.get('nit') or '').strip()
    empresa_nom = str(session.get('empresa') or '').strip()
    usuario_nom = str(session.get('nombre') or '').strip()
    cedula_usr = str(session.get('cedula') or '').strip()
    uid = session.get('usuario_id')

    if (not usuario_nom or not cedula_usr or cedula_usr == 'N/A') and uid and emp_id_str:
        cur.execute(
            "SELECT nombre, cedula FROM usuarios WHERE id = %s AND empresa_id = %s LIMIT 1",
            (uid, emp_id_str)
        )
        row_u = cur.fetchone()
        if row_u:
            if not usuario_nom:
                usuario_nom = str(row_u.get('nombre') if isinstance(row_u, dict) else row_u[0] or '').strip()
            if not cedula_usr or cedula_usr == 'N/A':
                cedula_usr = str(row_u.get('cedula') if isinstance(row_u, dict) else row_u[1] or '').strip()

    if not empresa_nom and emp_id_str:
        cur.execute(
            "SELECT nombre_comercial FROM empresas WHERE nit = %s LIMIT 1",
            (emp_id_str,)
        )
        row_e = cur.fetchone()
        if row_e:
            empresa_nom = str(row_e.get('nombre_comercial') if isinstance(row_e, dict) else row_e[0] or '').strip()

    cur.execute("""
        INSERT INTO registro_operaciones_bqa_one
        (empresa, empresa_id, backend_emisor, backend, datos, usuario, cedula)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
    """, (
        empresa_nom or 'Sistema',
        emp_id_str or '0',
        'WMS_Operador',
        'B_bp_operador_bodegas.py',
        payload,
        usuario_nom or 'Sistema',
        cedula_usr or 'N/A'
    ))


def _registrar_heartbeat_operador(uid, empresa_id):
    """
    Actualiza el pulso de actividad del operador validando pertenencia al inquilino
    (Ley 1) con reintento automático ante Deadlocks/Lock wait timeout (Ley 5).
    """
    if not uid or not empresa_id:
        return

    for intento in range(3):
        cur_hb = None
        try:
            cur_hb = mysql.connection.cursor()
            cur_hb.execute("""
                INSERT INTO monitoreo_actividad (id_usuario, ultima_actividad)
                SELECT id, NOW()
                FROM usuarios
                WHERE id = %s AND empresa_id = %s
                ON DUPLICATE KEY UPDATE ultima_actividad = NOW()
            """, (uid, empresa_id))
            mysql.connection.commit()
            return
        except Exception as e:
            try:
                mysql.connection.rollback()
            except Exception:
                pass
            if _es_error_concurrencia_mysql(e) and intento < 2:
                time.sleep(0.25 * (intento + 1))
                continue
            return
        finally:
            if cur_hb:
                cur_hb.close()


# ==============================================================================
# VISTA PRINCIPAL (OPERADOR EN CAMPO)
# ==============================================================================
@bp_oper_bodegas.route('/B_modulo_operador_bodegas.html')
@login_required_custom
@operador_bodegas_required
def bodega_operativa():
    uid = session.get('usuario_id')
    empresa_id = str(session.get('empresa_id', '')).strip()

    kpis = {
        'avance_porcentaje': 0,
        'items_completados': 0,
        'total_asignados': 0,
        'indice_novedades': 0.0,
        'velocidad_picking': 0.0
    }

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

        cur.execute("""
            SELECT 
                COUNT(*) as total_items,
                SUM(CASE WHEN p.estado_actividad IN ('ALISTADO', 'VERIFICADO', 'DESPACHADO', 'FINALIZADO', 'TERMINADO') THEN 1 ELSE 0 END) as completados,
                SUM(CASE WHEN p.novedad_alistamiento IS NOT NULL THEN 1 ELSE 0 END) as novedades,
                SUM(CASE WHEN p.fecha_inicio_alistamiento IS NOT NULL AND p.fecha_fin_alistamiento IS NOT NULL 
                         THEN TIMESTAMPDIFF(MINUTE, p.fecha_inicio_alistamiento, p.fecha_fin_alistamiento) ELSE 0 END) as minutos_totales
            FROM picking_importacion_raw p
            LEFT JOIN (
                SELECT id_empresa, TRIM(UPPER(marca)) AS marca_norm, MAX(operador_asignado) AS operador_asignado
                FROM fabricantes_proveedores
                WHERE id_empresa = %s AND TRIM(UPPER(marca)) != 'NO EN BASE DE DATOS'
                GROUP BY id_empresa, TRIM(UPPER(marca))
            ) fp ON TRIM(UPPER(p.marca)) = fp.marca_norm AND p.id_empresa = fp.id_empresa
            WHERE p.id_empresa = %s
              AND (p.id_auxiliar_asignado = %s OR (p.id_auxiliar_asignado IS NULL AND fp.operador_asignado = %s))
              AND p.puerta_asignada IS NOT NULL
              AND (p.estado_actividad IS NULL OR p.estado_actividad != 'PROMO_HUERFANA')
        """, (empresa_id, empresa_id, uid, uid))

        row = cur.fetchone()
        if row and row['total_items']:
            kpis['total_asignados'] = int(row['total_items'])
            kpis['items_completados'] = int(row['completados'] or 0)
            novedades = int(row['novedades'] or 0)
            mins = float(row['minutos_totales'] or 0)

            if kpis['total_asignados'] > 0:
                kpis['avance_porcentaje'] = round((kpis['items_completados'] / kpis['total_asignados']) * 100)

            if kpis['items_completados'] > 0:
                kpis['indice_novedades'] = round((novedades / kpis['items_completados']) * 100, 1)
                if mins > 0:
                    kpis['velocidad_picking'] = round(kpis['items_completados'] / mins, 2)
    except Exception:
        pass
    finally:
        if cur:
            cur.close()

    return render_template(
        'B_modulo_operador_bodegas.html',
        usuario=session.get('nombre'),
        nombre=session.get('nombre'),
        empresa=session.get('empresa'),
        nit=empresa_id,
        kpis=kpis,
        url_volver_hub='/hub_administracion/dashboard'
    )


# ==============================================================================
# APIs DE OPERACIÓN (MIS ÓRDENES Y LOTES)
# ==============================================================================
@bp_oper_bodegas.route('/api/operario/mis_ordenes')
@login_required_custom
@operador_bodegas_required
def operario_mis_ordenes():
    uid = session.get('usuario_id')
    empresa_id = str(session.get('empresa_id', '')).strip()
    _registrar_heartbeat_operador(uid, empresa_id)

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT 
                p.numero_orden_origen as orden, 
                MAX(p.zona) as zona, 
                MAX(p.secuencia_alistamiento) as secuencia,
                COUNT(*) as total_items, 
                CAST(SUM(CASE WHEN p.estado_actividad IN ('ALISTADO', 'VERIFICADO', 'DESPACHADO', 'FINALIZADO', 'TERMINADO') THEN 1 ELSE 0 END) AS SIGNED) as items_listos
            FROM picking_importacion_raw p
            LEFT JOIN (
                SELECT id_empresa, TRIM(UPPER(marca)) AS marca_norm, MAX(operador_asignado) AS operador_asignado
                FROM fabricantes_proveedores
                WHERE id_empresa = %s AND TRIM(UPPER(marca)) != 'NO EN BASE DE DATOS'
                GROUP BY id_empresa, TRIM(UPPER(marca))
            ) fp ON TRIM(UPPER(p.marca)) = fp.marca_norm AND p.id_empresa = fp.id_empresa
            WHERE p.id_empresa = %s 
              AND (p.id_auxiliar_asignado = %s OR (p.id_auxiliar_asignado IS NULL AND fp.operador_asignado = %s))
              AND p.puerta_asignada IS NOT NULL
              AND (p.estado_actividad IS NULL OR p.estado_actividad NOT IN ('VERIFICADO', 'DESPACHADO', 'FINALIZADO_TOTAL', 'TERMINADO', 'PROMO_HUERFANA'))
            GROUP BY p.numero_orden_origen
            HAVING items_listos < total_items
            ORDER BY secuencia ASC, orden ASC
        """, (empresa_id, empresa_id, uid, uid))
        data = cur.fetchall()
        return jsonify(data)
    except Exception:
        return jsonify([])
    finally:
        if cur:
            cur.close()


@bp_oper_bodegas.route('/api/operario/items_orden/<orden>')
@login_required_custom
@operador_bodegas_required
def operario_items_orden(orden):
    uid = session.get('usuario_id')
    empresa_id = str(session.get('empresa_id', '')).strip()
    _registrar_heartbeat_operador(uid, empresa_id)

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT 
                p.id, p.codigo_producto, p.descripcion_producto, 
                IFNULL(prod.ean, '') as ean_producto,
                IFNULL(prod.sku, '') as sku_producto,
                p.cajas_calculadas as req_cajas, p.unidades_calculadas as req_unidades,
                p.cajas_alistadas as act_cajas, p.unidades_alistadas as act_unidades, 
                p.estado_actividad, p.puerta_asignada, p.marca, p.novedad_alistamiento,
                p.id_supervisor_novedad,
                p.autorizacion_alistamiento,
                IFNULL(prod.unidad_embalaje, 'UND') as unidad_embalaje,
                CASE 
                    WHEN p.codigo_producto != 'SIN_CODIGO' AND p.marca != 'NO EN BASE DE DATOS' THEN 'Caso A'
                    WHEN p.codigo_producto = 'SIN_CODIGO' AND p.marca != 'NO EN BASE DE DATOS' THEN 'Caso B'
                    WHEN p.codigo_producto != 'SIN_CODIGO' AND p.marca = 'NO EN BASE DE DATOS' THEN 'Caso C'
                    ELSE 'Caso D'
                END as tipo_caso
            FROM picking_importacion_raw p
            LEFT JOIN productos prod 
                ON (TRIM(p.codigo_producto) = prod.ean OR TRIM(p.codigo_producto) = prod.sku) 
                AND p.id_empresa = prod.id_empresa
            LEFT JOIN (
                SELECT id_empresa, TRIM(UPPER(marca)) AS marca_norm, MAX(operador_asignado) AS operador_asignado
                FROM fabricantes_proveedores
                WHERE id_empresa = %s AND TRIM(UPPER(marca)) != 'NO EN BASE DE DATOS'
                GROUP BY id_empresa, TRIM(UPPER(marca))
            ) fp ON TRIM(UPPER(p.marca)) = fp.marca_norm AND p.id_empresa = fp.id_empresa
            LEFT JOIN configuracion_rutas_picking crp ON TRIM(UPPER(p.marca)) = TRIM(UPPER(crp.marca)) AND p.id_empresa = crp.id_empresa
            WHERE p.id_empresa = %s
              AND p.numero_orden_origen = %s
              AND (p.id_auxiliar_asignado = %s OR (p.id_auxiliar_asignado IS NULL AND fp.operador_asignado = %s))
              AND p.puerta_asignada IS NOT NULL
              AND (p.estado_actividad IS NULL OR p.estado_actividad != 'PROMO_HUERFANA')
            ORDER BY 
                CASE WHEN p.novedad_alistamiento IN ('DEVUELTO_VERIFICACION', 'DEVUELTO_CIEGAS') THEN 0 ELSE 1 END ASC,
                IFNULL(crp.secuencia_picking, 9999) ASC,
                CASE 
                    WHEN p.marca = 'NO EN BASE DE DATOS' THEN 99
                    WHEN p.codigo_producto != 'SIN_CODIGO' AND p.marca != 'NO EN BASE DE DATOS' THEN 1
                    WHEN p.codigo_producto = 'SIN_CODIGO' AND p.marca != 'NO EN BASE DE DATOS' THEN 2
                    WHEN p.codigo_producto != 'SIN_CODIGO' AND p.marca = 'NO EN BASE DE DATOS' THEN 3
                    ELSE 4
                END ASC,
                p.secuencia_alistamiento ASC, p.estado_actividad ASC, p.descripcion_producto ASC
        """, (empresa_id, empresa_id, orden, uid, uid))
        data = cur.fetchall()
        return jsonify(data)
    except Exception:
        return jsonify([])
    finally:
        if cur:
            cur.close()


@bp_oper_bodegas.route('/api/operario/confirmar_item', methods=['POST'])
@login_required_custom
@operador_bodegas_required
def operario_confirmar_item():
    uid = session.get('usuario_id')
    empresa_id = str(session.get('empresa_id', '')).strip()
    d = request.get_json(silent=True) or {}

    id_row = d.get('id_row')
    act_cajas = d.get('cajas_alistadas', 0)
    act_unidades = d.get('unidades_alistadas', 0)
    novedad = d.get('novedad', None)
    id_supervisor = d.get('id_supervisor', None)

    if not id_row:
        return jsonify({'error': 'Datos incompletos'}), 400

    try:
        act_cajas_num = float(act_cajas or 0)
        act_unidades_num = float(act_unidades or 0)
    except (TypeError, ValueError):
        return jsonify({'error': 'Cantidades inválidas'}), 400

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

            # Heartbeat transaccional validado por inquilino (Ley 1)
            cur.execute("""
                INSERT INTO monitoreo_actividad (id_usuario, ultima_actividad)
                SELECT id, NOW()
                FROM usuarios
                WHERE id = %s AND empresa_id = %s
                ON DUPLICATE KEY UPDATE ultima_actividad = NOW()
            """, (uid, empresa_id))

            # Lectura con bloqueo pesimista filtrado por inquilino (Ley 1 + Ley 5)
            cur.execute(
                "SELECT cajas_calculadas, unidades_calculadas, novedad_alistamiento, id_supervisor_novedad, id_auxiliar_asignado, marca FROM picking_importacion_raw WHERE id = %s AND id_empresa = %s FOR UPDATE",
                (id_row, empresa_id)
            )
            row = cur.fetchone()

            if not row:
                mysql.connection.rollback()
                return jsonify({'error': 'Item no encontrado'}), 404

            # Validación estricta de propiedad del ítem (Asignación Integral / Equitativa vs. Modalidad por Marcas)
            aux_actual = row.get('id_auxiliar_asignado')
            if aux_actual is not None:
                if int(aux_actual) != int(uid):
                    mysql.connection.rollback()
                    return jsonify({'error': 'Este ítem se encuentra asignado a otro operador.'}), 403
            else:
                marca_norm_item = str(row.get('marca') or '').strip().upper()
                cur.execute(
                    "SELECT MAX(operador_asignado) AS operador_asignado FROM fabricantes_proveedores WHERE id_empresa = %s AND TRIM(UPPER(marca)) = %s AND TRIM(UPPER(marca)) != 'NO EN BASE DE DATOS'",
                    (empresa_id, marca_norm_item)
                )
                fp_row = cur.fetchone()
                op_marca = fp_row.get('operador_asignado') if fp_row else None
                if not op_marca or int(op_marca) != int(uid):
                    mysql.connection.rollback()
                    return jsonify({'error': 'La marca de este producto no está asignada a tu terminal.'}), 403

            req_cajas_num = float(row.get('cajas_calculadas') or 0)
            req_unidades_num = float(row.get('unidades_calculadas') or 0)
            nov_previa = row.get('novedad_alistamiento')
            es_parcial_cant = (act_cajas_num < req_cajas_num or act_unidades_num < req_unidades_num)

            novedad_final = novedad
            id_supervisor_final = id_supervisor

            if not novedad_final or novedad_final in ('AUTORIZADO_CIEGAS', 'DEVUELTO_CIEGAS'):
                if nov_previa == 'AUTORIZADO_CIEGAS':
                    novedad_final = 'AUTORIZADO_CIEGAS'
                elif nov_previa == 'DEVUELTO_CIEGAS':
                    novedad_final = 'DEVUELTO_CIEGAS' if es_parcial_cant else 'AUTORIZADO_CIEGAS'
                elif nov_previa == 'DEVUELTO_VERIFICACION' and not novedad_final:
                    novedad_final = 'DEVUELTO_VERIFICACION' if es_parcial_cant else None

            if novedad_final in ('AUTORIZADO_CIEGAS', 'DEVUELTO_CIEGAS') and not id_supervisor_final:
                id_supervisor_final = row.get('id_supervisor_novedad')

            estado_final = 'ALISTADO'
            if novedad_final in ['NO_EN_BD', 'SIN_EAN', 'FALTA_EXISTENCIAS']:
                estado_final = 'EN_PROCESO'
            elif es_parcial_cant:
                estado_final = 'EN_PROCESO'

            # En modalidad por marcas, mantener id_auxiliar_asignado en NULL durante bloqueos Andon en cero
            # para permitir ruteo limpio si el Controlador formaliza una marca perteneciente a otro operador
            if aux_actual is None and novedad_final in ['NO_EN_BD', 'SIN_EAN', 'FALTA_EXISTENCIAS']:
                id_auxiliar_guardar = None
            else:
                id_auxiliar_guardar = uid

            # Si el ítem provenía de una devolución en muelle y ya completó su re-alistamiento,
            # limpiar los sellos previos de verificación para que reingrese limpio al backlog del Verificador
            if nov_previa in ('DEVUELTO_VERIFICACION', 'DEVUELTO_CIEGAS') and estado_final == 'ALISTADO':
                cur.execute("""
                    UPDATE picking_importacion_raw 
                    SET 
                        estado_actividad = %s, 
                        fecha_fin_alistamiento = NOW(),
                        cajas_alistadas = %s,
                        unidades_alistadas = %s,
                        cajas_verificadas = 0,
                        unidades_verificadas = 0,
                        id_verificador = NULL,
                        fecha_verificacion = NULL,
                        novedad_alistamiento = %s,
                        id_supervisor_novedad = %s,
                        id_auxiliar_asignado = %s,
                        nombre_auxiliar_asignado = %s
                    WHERE id = %s AND id_empresa = %s
                """, (
                    estado_final,
                    act_cajas,
                    act_unidades,
                    novedad_final,
                    id_supervisor_final,
                    id_auxiliar_guardar,
                    session.get('nombre'),
                    id_row,
                    empresa_id
                ))
            else:
                cur.execute("""
                    UPDATE picking_importacion_raw 
                    SET 
                        estado_actividad = %s, 
                        fecha_fin_alistamiento = NOW(),
                        cajas_alistadas = %s,
                        unidades_alistadas = %s,
                        novedad_alistamiento = %s,
                        id_supervisor_novedad = %s,
                        id_auxiliar_asignado = %s,
                        nombre_auxiliar_asignado = %s
                    WHERE id = %s AND id_empresa = %s
                """, (
                    estado_final,
                    act_cajas,
                    act_unidades,
                    novedad_final,
                    id_supervisor_final,
                    id_auxiliar_guardar,
                    session.get('nombre'),
                    id_row,
                    empresa_id
                ))

            # Registro atómico de auditoría BQA-ONE (Ley 8)
            datos_audit = dict(d)
            datos_audit['novedad'] = novedad_final
            datos_audit['id_supervisor'] = id_supervisor_final
            datos_audit['estado_final'] = estado_final
            _registrar_auditoria_oper_wms(cur, 'CONFIRMAR_ITEM_PICKING', datos_audit, empresa_id)

            mysql.connection.commit()

            if estado_final == 'EN_PROCESO':
                return jsonify({'status': 'ok', 'message': 'Guardado parcial exitoso. El ítem seguirá pendiente en tu lista.'})
            return jsonify({'status': 'ok', 'message': 'Item alistado, pendiente de verificación'})

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia_mysql(e) and intento < 2:
                time.sleep(0.3 * (intento + 1))
                continue
            return jsonify({'error': str(e)}), 500
        finally:
            if cur:
                cur.close()

    return jsonify({'error': 'Conflicto de concurrencia al confirmar el ítem. Intente nuevamente.'}), 500


@bp_oper_bodegas.route('/api/operario/mis_marcas')
@login_required_custom
@operador_bodegas_required
def operario_mis_marcas():
    uid = session.get('usuario_id')
    empresa_id = str(session.get('empresa_id', '')).strip()
    _registrar_heartbeat_operador(uid, empresa_id)

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT 
                p.marca, 
                MAX(p.secuencia_alistamiento) as secuencia,
                MAX(crp.secuencia_picking) as ruta_fisica,
                COUNT(DISTINCT p.numero_orden_origen) as total_ordenes,
                COUNT(*) as total_items, 
                CAST(SUM(CASE WHEN p.estado_actividad IN ('ALISTADO', 'VERIFICADO', 'DESPACHADO', 'FINALIZADO', 'TERMINADO') THEN 1 ELSE 0 END) AS SIGNED) as items_listos
            FROM picking_importacion_raw p
            LEFT JOIN (
                SELECT id_empresa, TRIM(UPPER(marca)) AS marca_norm, MAX(operador_asignado) AS operador_asignado
                FROM fabricantes_proveedores
                WHERE id_empresa = %s AND TRIM(UPPER(marca)) != 'NO EN BASE DE DATOS'
                GROUP BY id_empresa, TRIM(UPPER(marca))
            ) fp ON TRIM(UPPER(p.marca)) = fp.marca_norm AND p.id_empresa = fp.id_empresa
            LEFT JOIN configuracion_rutas_picking crp ON TRIM(UPPER(p.marca)) = TRIM(UPPER(crp.marca)) AND p.id_empresa = crp.id_empresa
            WHERE p.id_empresa = %s 
              AND (p.id_auxiliar_asignado = %s OR (p.id_auxiliar_asignado IS NULL AND fp.operador_asignado = %s))
              AND p.puerta_asignada IS NOT NULL
              AND (p.estado_actividad IS NULL OR p.estado_actividad NOT IN ('VERIFICADO', 'DESPACHADO', 'FINALIZADO_TOTAL', 'TERMINADO', 'PROMO_HUERFANA'))
            GROUP BY p.marca
            HAVING items_listos < total_items
            ORDER BY IFNULL(ruta_fisica, 9999) ASC, secuencia ASC, p.marca ASC
        """, (empresa_id, empresa_id, uid, uid))
        data = cur.fetchall()
        return jsonify(data)
    except Exception:
        return jsonify([])
    finally:
        if cur:
            cur.close()


@bp_oper_bodegas.route('/api/operario/items_lote/<marca>')
@login_required_custom
@operador_bodegas_required
def operario_items_lote(marca):
    uid = session.get('usuario_id')
    empresa_id = str(session.get('empresa_id', '')).strip()
    _registrar_heartbeat_operador(uid, empresa_id)

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT 
                p.id, p.codigo_producto, p.descripcion_producto, p.marca, p.zona, p.numero_orden_origen,
                IFNULL(prod.ean, '') as ean_producto,
                IFNULL(prod.sku, '') as sku_producto,
                p.cajas_calculadas as req_cajas, p.unidades_calculadas as req_unidades,
                p.cajas_alistadas as act_cajas, p.unidades_alistadas as act_unidades, 
                p.estado_actividad, p.puerta_asignada, p.novedad_alistamiento,
                p.id_supervisor_novedad,
                p.autorizacion_alistamiento,
                IFNULL(prod.unidad_embalaje, 'UND') as unidad_embalaje,
                CASE 
                    WHEN p.codigo_producto != 'SIN_CODIGO' AND p.marca != 'NO EN BASE DE DATOS' THEN 'Caso A'
                    WHEN p.codigo_producto = 'SIN_CODIGO' AND p.marca != 'NO EN BASE DE DATOS' THEN 'Caso B'
                    WHEN p.codigo_producto != 'SIN_CODIGO' AND p.marca = 'NO EN BASE DE DATOS' THEN 'Caso C'
                    ELSE 'Caso D'
                END as tipo_caso
            FROM picking_importacion_raw p
            LEFT JOIN productos prod 
                ON (TRIM(p.codigo_producto) = prod.ean OR TRIM(p.codigo_producto) = prod.sku) 
                AND p.id_empresa = prod.id_empresa
            LEFT JOIN (
                SELECT id_empresa, TRIM(UPPER(marca)) AS marca_norm, MAX(operador_asignado) AS operador_asignado
                FROM fabricantes_proveedores
                WHERE id_empresa = %s AND TRIM(UPPER(marca)) != 'NO EN BASE DE DATOS'
                GROUP BY id_empresa, TRIM(UPPER(marca))
            ) fp ON TRIM(UPPER(p.marca)) = fp.marca_norm AND p.id_empresa = fp.id_empresa
            LEFT JOIN configuracion_rutas_picking crp ON TRIM(UPPER(p.marca)) = TRIM(UPPER(crp.marca)) AND p.id_empresa = crp.id_empresa
            WHERE p.id_empresa = %s
              AND TRIM(UPPER(p.marca)) = TRIM(UPPER(%s))
              AND (p.id_auxiliar_asignado = %s OR (p.id_auxiliar_asignado IS NULL AND fp.operador_asignado = %s))
              AND p.puerta_asignada IS NOT NULL
              AND (p.estado_actividad IS NULL OR p.estado_actividad != 'PROMO_HUERFANA')
            ORDER BY 
                CASE WHEN p.novedad_alistamiento IN ('DEVUELTO_VERIFICACION', 'DEVUELTO_CIEGAS') THEN 0 ELSE 1 END ASC,
                IFNULL(crp.secuencia_picking, 9999) ASC,
                CASE 
                    WHEN p.marca = 'NO EN BASE DE DATOS' THEN 99
                    WHEN p.codigo_producto != 'SIN_CODIGO' AND p.marca != 'NO EN BASE DE DATOS' THEN 1
                    WHEN p.codigo_producto = 'SIN_CODIGO' AND p.marca != 'NO EN BASE DE DATOS' THEN 2
                    WHEN p.codigo_producto != 'SIN_CODIGO' AND p.marca = 'NO EN BASE DE DATOS' THEN 3
                    ELSE 4
                END ASC,
                p.estado_actividad ASC, p.secuencia_alistamiento ASC, p.numero_orden_origen ASC
        """, (empresa_id, empresa_id, marca, uid, uid))
        data = cur.fetchall()
        return jsonify(data)
    except Exception:
        return jsonify([])
    finally:
        if cur:
            cur.close()


# ==============================================================================
# VALIDACIÓN DE SEGURIDAD (SUPERVISOR / CONTROLADOR WMS / ADMIN OPERACIONES)
# ==============================================================================
@bp_oper_bodegas.route('/api/operario/validar_supervisor', methods=['POST'])
@login_required_custom
@operador_bodegas_required
def validar_supervisor():
    d = request.get_json(silent=True) or {}
    cedula = str(d.get('cedula') or '').strip()
    clave = d.get('clave')
    empresa_id = str(session.get('empresa_id', '')).strip()

    if not cedula or not clave:
        return jsonify({'error': 'Faltan credenciales obligatorias'}), 400

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT u.id,
                   u.password,
                   u.nombre,
                   u.perfil,
                   u.modulos_habilitados_usuario,
                   p.perfil AS nombre_perfil
            FROM usuarios u
            LEFT JOIN perfiles p
              ON (u.id_perfil = p.id OR (u.id_perfil IS NULL AND u.perfil = p.perfil AND u.empresa_id = p.nit))
            WHERE u.cedula = %s AND u.empresa_id = %s
            LIMIT 1
        """, (cedula, empresa_id))
        user = cur.fetchone()

        if not user:
            return jsonify({'error': 'Supervisor no encontrado o no pertenece a tu empresa'}), 404

        if not bcrypt.check_password_hash(user['password'], clave):
            return jsonify({'error': 'Contraseña incorrecta'}), 401

        perfil_sup = str(user.get('nombre_perfil') or user.get('perfil') or '').strip().lower()
        roles_supervision_directa = {
            'controlador_bodegas',
            'controlador_logistica',
            'admin_general',
            'administrador',
            'supervisor',
            'webmaster',
            'webmaster_admin',
            'gerente_bqa'
        }

        es_supervisor_valido = False
        if perfil_sup in roles_supervision_directa:
            es_supervisor_valido = True
        elif perfil_sup == 'administrador_operaciones':
            mods_usr = parsear_json_lista(user.get('modulos_habilitados_usuario'))
            mods_norm = {normalizar_clave_controlador(m) for m in mods_usr if m}
            if 'controlador_bodegas' in mods_norm:
                es_supervisor_valido = True

        if not es_supervisor_valido:
            return jsonify({'error': 'El usuario no cuenta con permisos de Controlador de Bodegas (WMS) o Supervisor'}), 403

        return jsonify({
            'status': 'ok',
            'id_supervisor': user['id'],
            'nombre': user['nombre']
        })
    except Exception as e:
        return jsonify({'error': str(e)}), 500
    finally:
        if cur:
            cur.close()


# ==============================================================================
# KPIS DEL OPERADOR EN TIEMPO REAL
# ==============================================================================
@bp_oper_bodegas.route('/api/operario/mis_kpis')
@login_required_custom
@operador_bodegas_required
def operario_mis_kpis():
    uid = session.get('usuario_id')
    empresa_id = str(session.get('empresa_id', '')).strip()
    _registrar_heartbeat_operador(uid, empresa_id)

    kpis = {
        'avance_porcentaje': 0,
        'items_completados': 0,
        'total_asignados': 0,
        'indice_novedades': 0.0,
        'velocidad_picking': 0.0
    }

    cur = None
    try:
        mysql.connection.commit()
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        cur.execute("""
            SELECT 
                COUNT(p.id) as total_items,
                SUM(CASE WHEN p.estado_actividad IN ('ALISTADO', 'VERIFICADO', 'DESPACHADO', 'FINALIZADO', 'TERMINADO') THEN 1 ELSE 0 END) as completados,
                SUM(CASE WHEN p.novedad_alistamiento IS NOT NULL THEN 1 ELSE 0 END) as novedades,
                SUM(CASE WHEN p.fecha_inicio_alistamiento IS NOT NULL AND p.fecha_fin_alistamiento IS NOT NULL 
                         THEN TIMESTAMPDIFF(MINUTE, p.fecha_inicio_alistamiento, p.fecha_fin_alistamiento) ELSE 0 END) as minutos_totales
            FROM picking_importacion_raw p
            LEFT JOIN (
                SELECT id_empresa, TRIM(UPPER(marca)) AS marca_norm, MAX(operador_asignado) AS operador_asignado
                FROM fabricantes_proveedores
                WHERE id_empresa = %s AND TRIM(UPPER(marca)) != 'NO EN BASE DE DATOS'
                GROUP BY id_empresa, TRIM(UPPER(marca))
            ) fp ON TRIM(UPPER(p.marca)) = fp.marca_norm AND p.id_empresa = fp.id_empresa
            WHERE p.id_empresa = %s 
              AND p.puerta_asignada IS NOT NULL
              AND (p.id_auxiliar_asignado = %s OR (p.id_auxiliar_asignado IS NULL AND fp.operador_asignado = %s))
              AND (p.estado_actividad IS NULL OR p.estado_actividad != 'PROMO_HUERFANA')
        """, (empresa_id, empresa_id, uid, uid))

        row = cur.fetchone()
        if row and row['total_items']:
            kpis['total_asignados'] = int(row['total_items'])
            kpis['items_completados'] = int(row['completados'] or 0)
            novedades = int(row['novedades'] or 0)
            mins = float(row['minutos_totales'] or 0)

            if kpis['total_asignados'] > 0:
                kpis['avance_porcentaje'] = round((kpis['items_completados'] / kpis['total_asignados']) * 100)

            if kpis['items_completados'] > 0:
                kpis['indice_novedades'] = round((novedades / kpis['items_completados']) * 100, 1)
                if mins > 0:
                    kpis['velocidad_picking'] = round(kpis['items_completados'] / mins, 2)
    except Exception:
        pass
    finally:
        if cur:
            cur.close()

    return jsonify(kpis)


# ==============================================================================
# CABECERAS HTTP ANTI-CACHÉ TRANSACCIONAL EN RESPUESTAS DEL BLUEPRINT (LEY 5)
# ==============================================================================
@bp_oper_bodegas.after_request
def aplicar_cabeceras_anticache_oper_wms(response):
    """
    Garantiza cabeceras HTTP anti-caché en todas las lecturas JSON y vistas HTML
    de picking móvil y monitoreo en tiempo real del Operador de Bodegas WMS.
    """
    content_type = response.headers.get('Content-Type', '')
    if 'application/json' in content_type or 'text/html' in content_type:
        response.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        response.headers['Pragma'] = 'no-cache'
        response.headers['Expires'] = '0'
    return response