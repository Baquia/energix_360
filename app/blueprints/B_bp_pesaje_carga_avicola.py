# MÓDULO: TRANSPORTE_CARGA | SUBMÓDULO: CARGA (BASCULA) | CONDICIÓN: OPCIONAL | TIPO: 2
# app/blueprints/B_bp_pesaje_carga_avicola.py
import os
import json
import time
import smtplib
from io import BytesIO
from datetime import datetime, timedelta
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

import MySQLdb
import MySQLdb.cursors
from flask import (
    Blueprint,
    render_template,
    request,
    jsonify,
    flash,
    redirect,
    session,
    url_for,
    send_file,
    current_app
)

# Importaciones de ReportLab para la construcción del documento físico
from reportlab.lib.pagesizes import letter
from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib import colors

from app import mysql
from app.utils import login_required_custom, submodulo_required

bp_gestion_carga = Blueprint('bp_gestion_carga', __name__, url_prefix='/bqa_bascula')


# ========================================================
# HELPER DE AUDITORÍA GLOBAL BQA-ONE (LEY 8 ESTRICTA)
# ========================================================
def _registrar_operacion_bascula(cur, id_empresa, empresa_nombre, usuario_nombre, datos_operacion):
    """
    Registra atómicamente toda mutación del submódulo de báscula en la tabla
    oficial `registro_operaciones_bqa_one` respetando su esquema estricto.
    """
    emp_id_str = str(id_empresa or session.get('empresa_id') or session.get('nit') or '0').strip()
    emp_nom = str(empresa_nombre or session.get('empresa') or 'Sistema').strip()
    usr_nom = str(usuario_nombre or session.get('nombre') or 'Sistema').strip()
    ced_usr = str(session.get('cedula') or '').strip()

    if (not ced_usr or ced_usr == 'N/A') and session.get('usuario_id') and emp_id_str != '0':
        cur.execute(
            "SELECT cedula, nombre FROM usuarios WHERE id = %s AND empresa_id = %s LIMIT 1",
            (session.get('usuario_id'), emp_id_str)
        )
        row_u = cur.fetchone()
        if row_u:
            if isinstance(row_u, dict):
                ced_usr = str(row_u.get('cedula') or 'N/A').strip()
                if usr_nom == 'Sistema' and row_u.get('nombre'):
                    usr_nom = str(row_u['nombre']).strip()
            else:
                ced_usr = str(row_u[0] or 'N/A').strip()
                if usr_nom == 'Sistema' and len(row_u) > 1 and row_u[1]:
                    usr_nom = str(row_u[1]).strip()

    if not ced_usr:
        ced_usr = 'N/A'

    if (not emp_nom or emp_nom == 'Sistema') and emp_id_str != '0':
        cur.execute("SELECT nombre_comercial FROM empresas WHERE nit = %s LIMIT 1", (emp_id_str,))
        row_e = cur.fetchone()
        if row_e:
            emp_nom = str(
                row_e['nombre_comercial'] if isinstance(row_e, dict) else row_e[0] or 'Sistema'
            ).strip()

    payload = json.dumps(datos_operacion, ensure_ascii=False, default=str)

    cur.execute("""
        INSERT INTO registro_operaciones_bqa_one
        (empresa, empresa_id, backend_emisor, backend, datos, usuario, cedula)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
    """, (
        emp_nom,
        emp_id_str,
        'B_bp_pesaje_carga_avicola.py',
        'bp_gestion_carga',
        payload,
        usr_nom,
        ced_usr
    ))


# ========================================================
# RUTA 1: PANEL DE REGISTRO DE BÁSCULA (GET)
# ========================================================
@bp_gestion_carga.route('/panel', methods=['GET'])
@login_required_custom
@submodulo_required('carga')
def panel_bascula():
    id_empresa = session.get('empresa_id')
    nit_activo = str(session.get('nit') or id_empresa or '').strip()
    nombre_usuario = session.get('nombre', 'Usuario')

    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        cur.execute(
            "SELECT placa FROM vehiculos WHERE id_empresa = %s ORDER BY placa ASC",
            (id_empresa,)
        )
        vehiculos = cur.fetchall()

        cur.execute("""
            SELECT nombre FROM usuarios
            WHERE empresa_id = %s AND perfil = 'auxiliar_transportecarga'
            ORDER BY nombre ASC
        """, (id_empresa,))
        auxiliares = cur.fetchall()

        cur.execute(
            "SELECT id, nombre_ruta, tipo_ruta FROM rutas WHERE id_empresa = %s ORDER BY nombre_ruta ASC",
            (id_empresa,)
        )
        rutas = cur.fetchall()

        cur.execute("""
            SELECT nombre FROM usuarios
            WHERE empresa_id = %s AND perfil = 'operador_transportecarga'
            ORDER BY nombre ASC
        """, (id_empresa,))
        conductores = cur.fetchall()
    finally:
        cur.close()

    return render_template(
        'B_pesaje_carga_avicola.html',
        usuario=nombre_usuario,
        nombre=nombre_usuario,
        empresa=session.get('empresa'),
        nit=nit_activo,
        active_module='bascula',
        vehiculos=vehiculos,
        auxiliares=auxiliares,
        rutas=rutas,
        conductores=conductores
    )


# ========================================================
# RUTA 2: API AJAX - PREOPERACIONAL
# ========================================================
@bp_gestion_carga.route('/api/validar_preoperacional', methods=['POST'])
@login_required_custom
@submodulo_required('carga')
def api_validar_preoperacional():
    data = request.get_json(silent=True) or {}
    placa = data.get('placa')
    conductor = data.get('conductor')
    id_empresa = session.get('empresa_id')

    if not placa or not conductor:
        return jsonify({'valido': False, 'mensaje': 'Seleccione placa y conductor para validar.'})

    hace_24h = datetime.now() - timedelta(days=1)
    hace_24h_str = hace_24h.strftime('%Y-%m-%d %H:%M:%S')

    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        cur.execute("""
            SELECT 1 FROM inspeccion_preoperacional_carga
            WHERE placa_vehiculo = %s AND nombre_conductor = %s AND id_empresa = %s
              AND CONCAT(fecha_inspeccion, ' ', hora_inspeccion) >= %s
            ORDER BY id_inspeccion DESC LIMIT 1
        """, (placa, conductor, id_empresa, hace_24h_str))
        preoperacional = cur.fetchone()
    finally:
        cur.close()

    if not preoperacional:
        return jsonify({
            'valido': False,
            'mensaje': f'El conductor {conductor} no ha registrado ninguna inspección diaria para el vehículo {placa} en las últimas 24 horas.'
        })

    return jsonify({
        'valido': True,
        'mensaje': f'✅ Control de Cumplimiento Exitoso: Inspección preoperacional registrada por {conductor}.'
    })


# ========================================================
# RUTA 3: PROCESAR PESAJE (POST - FOR UPDATE + RETRY + LEY 8)
# ========================================================
@bp_gestion_carga.route('/registrar_pesaje', methods=['POST'])
@login_required_custom
@submodulo_required('carga')
def procesar_pesaje_avicola():
    id_empresa = session.get('empresa_id')
    empresa_nombre = session.get('empresa')
    usuario_registro = session.get('nombre')

    tipo_vehiculo = request.form.get('tipo_vehiculo')
    tipo_carga = request.form.get('tipo_carga')
    auxiliar = request.form.get('auxiliar', 'N/A')
    peso_bascula = float(request.form.get('peso_bascula', 0) or 0)

    if tipo_carga == 'alimento':
        total_canastas = 0
        peso_unitario = 0.0
    else:
        total_canastas = int(request.form.get('total_canastas', 0) or 0)
        peso_unitario = float(request.form.get('peso_unitario_canasta', 2.0) or 2.0)

    rutas_seleccionadas = request.form.getlist('rutas_array[]')
    rutas_json = json.dumps(rutas_seleccionadas, ensure_ascii=False)

    remisiones_numeros = request.form.getlist('remision_numero[]')
    remisiones_pesos = request.form.getlist('remision_peso[]')

    fecha_actual = datetime.now()
    fecha_str = fecha_actual.strftime("%Y%m%d")

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)

            if tipo_vehiculo == 'propio':
                placa = str(request.form.get('placa_propio', '')).upper().strip()
                conductor = request.form.get('conductor_propio', '')

                cur.execute(
                    "SELECT peso_vacio, `capacidad (kg)` FROM vehiculos WHERE placa = %s AND id_empresa = %s FOR UPDATE",
                    (placa, id_empresa)
                )
                veh_data = cur.fetchone()
                if not veh_data:
                    mysql.connection.rollback()
                    flash(f"Error: Placa {placa} no encontrada.", "danger")
                    return redirect(url_for('bp_gestion_carga.panel_bascula'))

                tara_camion = float(veh_data['peso_vacio'] or 0)
                capacidad_camion = float(veh_data['capacidad (kg)'] or 0)
            else:
                placa = str(request.form.get('placa_tercero', '')).upper().strip()
                tara_camion = float(request.form.get('tara_tercero', 0) or 0)
                capacidad_camion = float(request.form.get('capacidad_tercero', 0) or 0)
                conductor = request.form.get('conductor_tercero', '')

            peso_canastas_total = total_canastas * peso_unitario
            kg_pesados_neto = peso_bascula - tara_camion - peso_canastas_total

            if kg_pesados_neto < 0:
                mysql.connection.rollback()
                flash(
                    "Error Operativo: El cálculo de peso neto arrojó un valor negativo. Revise la tara y báscula.",
                    "danger"
                )
                return redirect(url_for('bp_gestion_carga.panel_bascula'))

            # Bloqueo pesimista para generación atómica del consecutivo diario por placa e inquilino
            cur.execute("""
                SELECT COUNT(*) AS total
                FROM pesajes_producto_avicola
                WHERE placa = %s
                  AND id_empresa = %s
                  AND tipo_registro = 'cierre_pesaje'
                  AND DATE(fecha_hora) = CURDATE()
                FOR UPDATE
            """, (placa, id_empresa))
            num_viaje = int(cur.fetchone()['total']) + 1
            consecutivo = f"Viaje-{placa}-{fecha_str}-{num_viaje:02d}"

            kg_remisiones_total = 0.0
            for i in range(len(remisiones_numeros)):
                p_rem = float(remisiones_pesos[i] or 0)
                kg_remisiones_total += p_rem
                cur.execute("""
                    INSERT INTO pesajes_producto_avicola
                    (id_empresa, empresa, fecha_hora, consecutivo_viaje, tipo_registro, tipo_vehiculo, tipo_carga, placa, numero_remision, kg_remision, registro)
                    VALUES (%s, %s, %s, %s, 'remision', %s, %s, %s, %s, %s, %s)
                """, (
                    id_empresa,
                    empresa_nombre,
                    fecha_actual,
                    consecutivo,
                    tipo_vehiculo,
                    tipo_carga,
                    placa,
                    remisiones_numeros[i],
                    p_rem,
                    usuario_registro
                ))

            diferencia_abs = abs(kg_pesados_neto - kg_remisiones_total)
            porcentaje_diferencia = (diferencia_abs / kg_remisiones_total * 100) if kg_remisiones_total > 0 else 0
            capacidad_usada = (kg_pesados_neto / capacidad_camion * 100) if capacidad_camion > 0 else 0

            aprobado = 'si' if porcentaje_diferencia <= 1.5 else 'rev-despachos'

            cur.execute("""
                INSERT INTO pesajes_producto_avicola
                (id_empresa, empresa, fecha_hora, consecutivo_viaje, tipo_registro, tipo_vehiculo, tipo_carga, placa, rutas_y_kilos,
                 conductor, auxiliar, total_canastas, peso_unitario_canasta, peso_canastas, kg_pesados, porcentaje_diferencia,
                 capacidad_usada, aprobado, registro)
                VALUES (%s, %s, %s, %s, 'cierre_pesaje', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, (
                id_empresa,
                empresa_nombre,
                fecha_actual,
                consecutivo,
                tipo_vehiculo,
                tipo_carga,
                placa,
                rutas_json,
                conductor,
                auxiliar,
                total_canastas,
                peso_unitario,
                peso_canastas_total,
                kg_pesados_neto,
                round(porcentaje_diferencia, 2),
                round(capacidad_usada, 2),
                aprobado,
                usuario_registro
            ))

            _registrar_operacion_bascula(
                cur,
                id_empresa,
                empresa_nombre,
                usuario_registro,
                {
                    "accion": "REGISTRAR_PESAJE_AVICOLA",
                    "consecutivo_viaje": consecutivo,
                    "placa": placa,
                    "tipo_vehiculo": tipo_vehiculo,
                    "tipo_carga": tipo_carga,
                    "conductor": conductor,
                    "auxiliar": auxiliar,
                    "peso_bascula": peso_bascula,
                    "kg_remisiones_total": round(kg_remisiones_total, 2),
                    "kg_pesados_neto": round(kg_pesados_neto, 2),
                    "porcentaje_diferencia": round(porcentaje_diferencia, 2),
                    "capacidad_usada": round(capacidad_usada, 2),
                    "aprobado": aprobado,
                    "cantidad_remisiones": len(remisiones_numeros)
                }
            )

            mysql.connection.commit()

            if aprobado == 'si':
                flash(
                    f"✅ Pesaje {consecutivo} registrado. Diferencia {round(porcentaje_diferencia, 2)}%.",
                    "success"
                )
                return redirect(url_for('bp_gestion_carga.panel_bascula', descargar_id=consecutivo))
            else:
                flash(
                    f"⚠️ Alerta en Viaje {consecutivo}: Desfase del {round(porcentaje_diferencia, 2)}%. Bloqueado para despacho.",
                    "warning"
                )
                return redirect(url_for('bp_gestion_carga.panel_bascula'))

        except MySQLdb.OperationalError as e:
            mysql.connection.rollback()
            if e.args and e.args[0] in (1213, 1205) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            flash(f"Error de concurrencia en base de datos: {str(e)}", "danger")
            return redirect(url_for('bp_gestion_carga.panel_bascula'))
        except Exception as e:
            mysql.connection.rollback()
            if ('1213' in str(e) or 'deadlock' in str(e).lower() or 'lock wait timeout' in str(e).lower()) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            flash(f"Error interno: {str(e)}", "danger")
            return redirect(url_for('bp_gestion_carga.panel_bascula'))
        finally:
            if cur:
                cur.close()

    flash("No fue posible completar el registro tras varios intentos por alta concurrencia.", "danger")
    return redirect(url_for('bp_gestion_carga.panel_bascula'))


# ========================================================
# RUTA 4: REPORTES Y MÉTRICAS
# ========================================================
@bp_gestion_carga.route('/reportes', methods=['GET'])
@login_required_custom
@submodulo_required('carga')
def reportes_bascula():
    id_empresa = session.get('empresa_id')
    nit_activo = str(session.get('nit') or id_empresa or '').strip()
    nombre_usuario = session.get('nombre', 'Usuario')

    fecha_inicio = request.args.get('fecha_inicio', (datetime.now() - timedelta(days=30)).strftime('%Y-%m-%d'))
    fecha_fin = request.args.get('fecha_fin', datetime.now().strftime('%Y-%m-%d'))
    tipo_flota = request.args.get('tipo_flota', 'todas')
    tipo_carga = request.args.get('tipo_carga', 'todas')
    placa_filtro = request.args.get('placa', 'todas')

    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        cur.execute(
            "SELECT DISTINCT placa FROM pesajes_producto_avicola WHERE id_empresa = %s ORDER BY placa",
            (id_empresa,)
        )
        placas_historicas = cur.fetchall()

        query = """
            SELECT c.*,
                   (SELECT SUM(r.kg_remision)
                    FROM pesajes_producto_avicola r
                    WHERE r.consecutivo_viaje = c.consecutivo_viaje
                      AND r.id_empresa = c.id_empresa
                      AND r.tipo_registro = 'remision') as total_teorico
            FROM pesajes_producto_avicola c
            WHERE c.id_empresa = %s AND c.tipo_registro = 'cierre_pesaje'
              AND DATE(c.fecha_hora) BETWEEN %s AND %s
        """
        params = [id_empresa, fecha_inicio, fecha_fin]

        if tipo_flota != 'todas':
            query += " AND c.tipo_vehiculo = %s"
            params.append(tipo_flota)
        if tipo_carga != 'todas':
            query += " AND c.tipo_carga = %s"
            params.append(tipo_carga)
        if placa_filtro != 'todas':
            query += " AND c.placa = %s"
            params.append(placa_filtro)

        query += " ORDER BY c.fecha_hora DESC"

        cur.execute(query, tuple(params))
        viajes = cur.fetchall()

        query_ef = """
            SELECT p.placa, v.caja_de_carga, AVG(p.capacidad_usada) as prom_cap_usada
            FROM pesajes_producto_avicola p
            JOIN vehiculos v ON p.placa = v.placa AND p.id_empresa = v.id_empresa
            WHERE p.id_empresa = %s AND p.tipo_registro = 'cierre_pesaje' AND p.tipo_vehiculo = 'propio'
              AND DATE(p.fecha_hora) BETWEEN %s AND %s
        """
        params_ef = [id_empresa, fecha_inicio, fecha_fin]
        if tipo_carga != 'todas':
            query_ef += " AND p.tipo_carga = %s"
            params_ef.append(tipo_carga)
        if placa_filtro != 'todas':
            query_ef += " AND p.placa = %s"
            params_ef.append(placa_filtro)

        query_ef += " GROUP BY p.placa, v.caja_de_carga ORDER BY prom_cap_usada DESC"
        cur.execute(query_ef, tuple(params_ef))
        data_eficiencia = cur.fetchall()
    finally:
        cur.close()

    kpis = {
        'total_viajes': len(viajes),
        'kg_pollo_pie': 0,
        'kg_pollo_canal': 0,
        'kg_alimento': 0,
        'viajes_con_desviacion': 0
    }

    for v in viajes:
        peso_neto = float(v['kg_pesados'] or 0)
        if v['tipo_carga'] == 'pollo_pie':
            kpis['kg_pollo_pie'] += peso_neto
        elif v['tipo_carga'] == 'pollo_canal':
            kpis['kg_pollo_canal'] += peso_neto
        elif v['tipo_carga'] == 'alimento':
            kpis['kg_alimento'] += peso_neto

        if v['aprobado'] == 'rev-despachos':
            kpis['viajes_con_desviacion'] += 1

    eficiencia = {
        'global': 0.0,
        'por_tipo': {},
        'por_placa': []
    }

    if data_eficiencia:
        suma_total = 0
        for e in data_eficiencia:
            promedio_placa = float(e['prom_cap_usada'] or 0)
            tipo_veh = str(e['caja_de_carga']).capitalize()

            eficiencia['por_placa'].append({'placa': e['placa'], 'promedio': promedio_placa, 'tipo': tipo_veh})
            suma_total += promedio_placa

            if tipo_veh not in eficiencia['por_tipo']:
                eficiencia['por_tipo'][tipo_veh] = {'suma': 0, 'conteo': 0}
            eficiencia['por_tipo'][tipo_veh]['suma'] += promedio_placa
            eficiencia['por_tipo'][tipo_veh]['conteo'] += 1

        eficiencia['global'] = round(suma_total / len(data_eficiencia), 1)

        for tipo, valores in list(eficiencia['por_tipo'].items()):
            eficiencia['por_tipo'][tipo] = round(valores['suma'] / valores['conteo'], 1)

    return render_template(
        'B_pesaje_carga_avicola.html',
        usuario=nombre_usuario,
        nombre=nombre_usuario,
        empresa=session.get('empresa'),
        nit=nit_activo,
        active_module='reportes',
        placas_historicas=placas_historicas,
        viajes=viajes,
        kpis=kpis,
        eficiencia=eficiencia,
        filtros={
            'fecha_inicio': fecha_inicio,
            'fecha_fin': fecha_fin,
            'tipo_flota': tipo_flota,
            'tipo_carga': tipo_carga,
            'placa': placa_filtro
        }
    )


# ========================================================
# RUTA 5: DESCARGAR MANIFIESTO EN PDF
# ========================================================
@bp_gestion_carga.route('/descargar_manifiesto/<consecutivo>', methods=['GET'])
@login_required_custom
@submodulo_required('carga')
def generar_manifiesto_pdf(consecutivo):
    id_empresa = session.get('empresa_id')
    empresa_nombre = session.get('empresa')
    nit_mostrar = session.get('nit') or id_empresa or 'N/A'

    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        cur.execute(
            "SELECT * FROM pesajes_producto_avicola WHERE consecutivo_viaje = %s AND id_empresa = %s",
            (consecutivo, id_empresa)
        )
        filas = cur.fetchall()
    finally:
        cur.close()

    if not filas:
        return "Error: No se encontraron datos.", 404

    cierre = None
    remisiones = []
    kg_remisiones_total = 0.0

    for fila in filas:
        if fila['tipo_registro'] == 'cierre_pesaje':
            cierre = fila
        elif fila['tipo_registro'] == 'remision':
            remisiones.append(fila)
            kg_remisiones_total += float(fila['kg_remision'] or 0)

    if not cierre:
        return "Error: Datos incompletos.", 500

    buffer = BytesIO()
    doc = SimpleDocTemplate(
        buffer,
        pagesize=letter,
        rightMargin=40,
        leftMargin=40,
        topMargin=40,
        bottomMargin=40
    )
    story = []
    styles = getSampleStyleSheet()

    title_style = ParagraphStyle(
        'DocTitle',
        parent=styles['Heading1'],
        fontSize=18,
        leading=22,
        textColor=colors.HexColor('#015249'),
        alignment=1
    )
    subtitle_style = ParagraphStyle(
        'DocSub',
        parent=styles['Normal'],
        fontSize=10,
        leading=14,
        textColor=colors.HexColor('#6b7280'),
        alignment=1
    )
    cell_style = ParagraphStyle('CellText', parent=styles['Normal'], fontSize=9, leading=12)
    cell_bold = ParagraphStyle('CellBold', parent=styles['Normal'], fontSize=9, leading=12, fontName='Helvetica-Bold')

    story.append(Paragraph("<b>BQA ONE - MANIFIESTO DE CARGA</b>", title_style))
    story.append(Paragraph(f"Empresa: {empresa_nombre} | NIT: {nit_mostrar}", subtitle_style))
    story.append(Spacer(1, 15))

    rutas_lista = json.loads(cierre['rutas_y_kilos']) if cierre['rutas_y_kilos'] else []
    tc_format = cierre['tipo_carga'].replace('_', ' ').capitalize()

    meta_data = [
        [
            Paragraph("<b>Viaje:</b>", cell_style),
            Paragraph(consecutivo, cell_bold),
            Paragraph("<b>Fecha:</b>", cell_style),
            Paragraph(cierre['fecha_hora'].strftime('%Y-%m-%d %H:%M'), cell_style)
        ],
        [
            Paragraph("<b>Placa:</b>", cell_style),
            Paragraph(cierre['placa'], cell_bold),
            Paragraph("<b>Carga:</b>", cell_style),
            Paragraph(tc_format, cell_bold)
        ],
        [
            Paragraph("<b>Conductor:</b>", cell_style),
            Paragraph(cierre['conductor'] or '', cell_style),
            Paragraph("<b>Auxiliar:</b>", cell_style),
            Paragraph(cierre['auxiliar'] or 'N/A', cell_style)
        ],
        [
            Paragraph("<b>Rutas:</b>", cell_style),
            Paragraph(", ".join(rutas_lista), cell_style),
            Paragraph("<b>Operador:</b>", cell_style),
            Paragraph(cierre['registro'] or '', cell_style)
        ]
    ]
    t_meta = Table(meta_data, colWidths=[100, 160, 100, 170])
    t_meta.setStyle(TableStyle([
        ('BACKGROUND', (0, 0), (-1, -1), colors.HexColor('#f9fafb')),
        ('BOX', (0, 0), (-1, -1), 1, colors.HexColor('#e5e7eb')),
        ('INNERGRID', (0, 0), (-1, -1), 0.5, colors.HexColor('#e5e7eb')),
        ('VALIGN', (0, 0), (-1, -1), 'MIDDLE'),
        ('TOPPADDING', (0, 0), (-1, -1), 6),
        ('BOTTOMPADDING', (0, 0), (-1, -1), 6),
    ]))
    story.append(t_meta)
    story.append(Spacer(1, 15))

    balanza_data = [
        [Paragraph("<b>Peso Neto Mercancía:</b>", cell_style), Paragraph(f"<b>{float(cierre['kg_pesados']):,.1f} Kg</b>", cell_bold)],
        [Paragraph("<b>Declarado Remisiones:</b>", cell_style), Paragraph(f"{kg_remisiones_total:,.1f} Kg", cell_style)],
        [Paragraph("<b>Diferencia:</b>", cell_style), Paragraph(f"{float(cierre['porcentaje_diferencia'])} %", cell_bold)]
    ]
    if cierre['tipo_carga'] != 'alimento':
        balanza_data.append([Paragraph("<b>Total Empaques:</b>", cell_style), Paragraph(str(cierre['total_canastas']), cell_style)])

    t_bal = Table(balanza_data, colWidths=[150, 150])
    story.append(t_bal)

    doc.build(story)
    buffer.seek(0)

    return send_file(
        buffer,
        as_attachment=True,
        download_name=f"Manifiesto_{consecutivo}.pdf",
        mimetype='application/pdf'
    )


# ========================================================
# RUTA 6: GENERAR REPORTE GLOBAL EN PDF
# ========================================================
@bp_gestion_carga.route('/descargar_reporte_pdf', methods=['GET'])
@login_required_custom
@submodulo_required('carga')
def descargar_reporte_pdf():
    id_empresa = session.get('empresa_id')
    empresa_nombre = session.get('empresa')

    fecha_inicio = request.args.get('fecha_inicio', (datetime.now() - timedelta(days=30)).strftime('%Y-%m-%d'))
    fecha_fin = request.args.get('fecha_fin', datetime.now().strftime('%Y-%m-%d'))
    tipo_flota = request.args.get('tipo_flota', 'todas')
    tipo_carga = request.args.get('tipo_carga', 'todas')
    placa_filtro = request.args.get('placa', 'todas')

    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        query = """
            SELECT c.*,
                   (SELECT SUM(r.kg_remision)
                    FROM pesajes_producto_avicola r
                    WHERE r.consecutivo_viaje = c.consecutivo_viaje
                      AND r.id_empresa = c.id_empresa
                      AND r.tipo_registro = 'remision') as total_teorico
            FROM pesajes_producto_avicola c
            WHERE c.id_empresa = %s AND c.tipo_registro = 'cierre_pesaje'
              AND DATE(c.fecha_hora) BETWEEN %s AND %s
        """
        params = [id_empresa, fecha_inicio, fecha_fin]
        if tipo_flota != 'todas':
            query += " AND c.tipo_vehiculo = %s"
            params.append(tipo_flota)
        if tipo_carga != 'todas':
            query += " AND c.tipo_carga = %s"
            params.append(tipo_carga)
        if placa_filtro != 'todas':
            query += " AND c.placa = %s"
            params.append(placa_filtro)
        query += " ORDER BY c.fecha_hora DESC"

        cur.execute(query, tuple(params))
        viajes = cur.fetchall()

        data_eficiencia = []
        if tipo_flota in ['todas', 'propio']:
            query_ef = """
                SELECT p.placa, v.caja_de_carga, AVG(p.capacidad_usada) as prom_cap_usada
                FROM pesajes_producto_avicola p
                JOIN vehiculos v ON p.placa = v.placa AND p.id_empresa = v.id_empresa
                WHERE p.id_empresa = %s AND p.tipo_registro = 'cierre_pesaje' AND p.tipo_vehiculo = 'propio'
                  AND DATE(p.fecha_hora) BETWEEN %s AND %s
            """
            params_ef = [id_empresa, fecha_inicio, fecha_fin]
            if tipo_carga != 'todas':
                query_ef += " AND p.tipo_carga = %s"
                params_ef.append(tipo_carga)
            if placa_filtro != 'todas':
                query_ef += " AND p.placa = %s"
                params_ef.append(placa_filtro)

            query_ef += " GROUP BY p.placa, v.caja_de_carga ORDER BY prom_cap_usada DESC"
            cur.execute(query_ef, tuple(params_ef))
            data_eficiencia = cur.fetchall()
    finally:
        cur.close()

    buffer = BytesIO()
    doc = SimpleDocTemplate(
        buffer,
        pagesize=letter,
        rightMargin=30,
        leftMargin=30,
        topMargin=30,
        bottomMargin=30
    )
    story = []
    styles = getSampleStyleSheet()

    title_style = ParagraphStyle(
        'DocTitle',
        parent=styles['Heading1'],
        fontSize=16,
        textColor=colors.HexColor('#015249'),
        alignment=1
    )
    sub_style = ParagraphStyle(
        'DocSub',
        parent=styles['Normal'],
        fontSize=10,
        textColor=colors.HexColor('#6b7280'),
        alignment=1
    )
    cell_style = ParagraphStyle('CellText', parent=styles['Normal'], fontSize=8)

    story.append(Paragraph("<b>REPORTE AUDITORÍA BÁSCULA - BQA ONE</b>", title_style))
    story.append(Paragraph(f"Empresa: {empresa_nombre} | Periodo: {fecha_inicio} al {fecha_fin}", sub_style))
    story.append(Spacer(1, 15))

    if data_eficiencia:
        story.append(Paragraph(
            "<b>Eficiencia de Ocupación (Flota Propia)</b>",
            ParagraphStyle('H2', fontSize=10, textColor=colors.HexColor('#015249'))
        ))
        story.append(Spacer(1, 5))
        eff_data = [["Placa", "Tipo Vehículo", "Promedio Capacidad Usada (%)"]]
        for e in data_eficiencia:
            eff_data.append([
                e['placa'],
                str(e['caja_de_carga']).capitalize(),
                f"{float(e['prom_cap_usada'] or 0):.1f}%"
            ])

        t_eff = Table(eff_data, colWidths=[100, 150, 150])
        t_eff.setStyle(TableStyle([
            ('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#015249')),
            ('TEXTCOLOR', (0, 0), (-1, 0), colors.white),
            ('ALIGN', (0, 0), (-1, -1), 'CENTER'),
            ('FONTNAME', (0, 0), (-1, 0), 'Helvetica-Bold'),
            ('BOTTOMPADDING', (0, 0), (-1, 0), 8),
            ('GRID', (0, 0), (-1, -1), 0.5, colors.HexColor('#e5e7eb')),
        ]))
        story.append(t_eff)
        story.append(Spacer(1, 15))

    story.append(Paragraph(
        "<b>Detalle de Viajes</b>",
        ParagraphStyle('H2', fontSize=10, textColor=colors.HexColor('#015249'))
    ))
    story.append(Spacer(1, 5))
    viajes_data = [["Fecha", "Viaje", "Placa", "Carga", "Teórico (Kg)", "Báscula (Kg)", "Desv %"]]

    for v in viajes:
        viajes_data.append([
            v['fecha_hora'].strftime('%d/%m/%Y'),
            Paragraph(v['consecutivo_viaje'], cell_style),
            v['placa'],
            v['tipo_carga'].replace('_', ' ').capitalize(),
            f"{float(v['total_teorico'] or 0):,.1f}",
            f"{float(v['kg_pesados'] or 0):,.1f}",
            f"{float(v['porcentaje_diferencia'] or 0):.1f}%"
        ])

    t_viajes = Table(viajes_data, colWidths=[60, 160, 50, 80, 60, 70, 50])
    t_viajes.setStyle(TableStyle([
        ('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#015249')),
        ('TEXTCOLOR', (0, 0), (-1, 0), colors.white),
        ('FONTNAME', (0, 0), (-1, 0), 'Helvetica-Bold'),
        ('FONTSIZE', (0, 0), (-1, -1), 8),
        ('GRID', (0, 0), (-1, -1), 0.5, colors.HexColor('#e5e7eb')),
        ('ALIGN', (4, 1), (6, -1), 'RIGHT'),
    ]))
    story.append(t_viajes)

    doc.build(story)
    buffer.seek(0)

    return send_file(
        buffer,
        as_attachment=True,
        download_name=f"Reporte_Bascula_{fecha_inicio}_al_{fecha_fin}.pdf",
        mimetype='application/pdf'
    )


# ========================================================
# RUTA 7: CRON - REPORTE DIARIO 8:00 AM (MULTI-TENANT ESTRICTO)
# ========================================================
@bp_gestion_carga.route('/cron/reporte_diario_logistica', methods=['GET'])
def cron_reporte_diario_logistica():
    token_esperado = current_app.config.get('BQA_CRON_TOKEN') or os.environ.get('BQA_CRON_TOKEN', 'BQA_CRON_2026')
    if request.args.get('token') != token_esperado:
        return jsonify({"success": False, "message": "No autorizado"}), 403

    ayer = datetime.now() - timedelta(days=1)
    fecha_ayer_str = ayer.strftime('%Y-%m-%d')

    email_user = current_app.config.get('EMAIL_USER') or os.environ.get("EMAIL_USER")
    email_pass = current_app.config.get('EMAIL_PASS') or os.environ.get("EMAIL_PASS")
    email_host = current_app.config.get('EMAIL_HOST') or os.environ.get("EMAIL_HOST", "smtp.gmail.com")
    try:
        email_port = int(current_app.config.get('EMAIL_PORT') or os.environ.get("EMAIL_PORT", "587"))
    except (ValueError, TypeError):
        email_port = 587

    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        cur.execute("""
            SELECT DISTINCT id_empresa, empresa
            FROM pesajes_producto_avicola
            WHERE id_empresa IS NOT NULL
              AND DATE(fecha_hora) = %s
              AND tipo_vehiculo = 'propio'
              AND tipo_registro = 'cierre_pesaje'
        """, (fecha_ayer_str,))
        empresas_activas = cur.fetchall()

        for emp in empresas_activas:
            id_empresa = emp['id_empresa']
            nombre_empresa = emp['empresa']

            cur.execute("""
                SELECT p.placa, v.caja_de_carga, AVG(p.capacidad_usada) as prom_cap_usada, COUNT(*) as total_viajes
                FROM pesajes_producto_avicola p
                JOIN vehiculos v ON p.placa = v.placa AND p.id_empresa = v.id_empresa
                WHERE p.id_empresa = %s
                  AND DATE(p.fecha_hora) = %s
                  AND p.tipo_vehiculo = 'propio'
                  AND p.tipo_registro = 'cierre_pesaje'
                GROUP BY p.placa, v.caja_de_carga
                ORDER BY prom_cap_usada DESC
            """, (id_empresa, fecha_ayer_str))
            resultados = cur.fetchall()

            if not resultados:
                continue

            # Validación Multi-Tenant estricta sobre contactos (WHERE id_empresa = %s)
            cur.execute("""
                SELECT email FROM contactos
                WHERE id_empresa = %s
                  AND LOWER(TRIM(area_contacto)) = 'logistica'
                  AND email IS NOT NULL
                  AND TRIM(email) != ''
            """, (id_empresa,))
            contactos = cur.fetchall()
            destinatarios = [str(c['email']).strip() for c in contactos if c.get('email')]

            if not destinatarios:
                continue

            filas_html = ""
            for r in resultados:
                eff = float(r['prom_cap_usada'] or 0)
                color = "#16a34a" if eff >= 80 else ("#f59e0b" if eff >= 60 else "#dc2626")
                filas_html += f"""
                    <tr style="border-bottom: 1px solid #eee;">
                        <td style="padding: 10px;"><strong>{r['placa']}</strong> <span style="color:#666; font-size:11px;">({str(r['caja_de_carga']).capitalize()})</span></td>
                        <td style="padding: 10px; text-align:center;">{r['total_viajes']}</td>
                        <td style="padding: 10px; text-align:right; font-weight:bold; color:{color};">{eff:.1f}%</td>
                    </tr>
                """

            cuerpo_correo = f"""
            <!DOCTYPE html>
            <html>
            <body style="font-family: Arial, sans-serif; background-color: #f4f4f4; padding: 20px;">
                <div style="max-width: 600px; margin: 0 auto; background: #ffffff; border-radius: 8px; overflow: hidden; box-shadow: 0 4px 10px rgba(0,0,0,0.1);">
                    <div style="background-color: #015249; color: white; padding: 20px; text-align: center;">
                        <h2 style="margin: 0;">Reporte Diario de Ocupación Logística</h2>
                        <p style="margin: 5px 0 0 0; font-size: 14px; opacity: 0.9;">Operación del {ayer.strftime('%d/%m/%Y')}</p>
                    </div>
                    <div style="padding: 25px;">
                        <p style="color: #333;">Estimado equipo de Logística de <strong>{nombre_empresa}</strong>,</p>
                        <p style="color: #555; line-height: 1.5;">A continuación, se presenta el resumen de eficiencia de ocupación de la flota propia despachada en la jornada anterior:</p>

                        <table style="width: 100%; border-collapse: collapse; margin-top: 20px; font-size: 14px;">
                            <thead>
                                <tr style="background-color: #f8f9fa;">
                                    <th style="padding: 12px; text-align: left; color: #666; border-bottom: 2px solid #ddd;">Vehículo</th>
                                    <th style="padding: 12px; text-align: center; color: #666; border-bottom: 2px solid #ddd;">Viajes</th>
                                    <th style="padding: 12px; text-align: right; color: #666; border-bottom: 2px solid #ddd;">% Ocupación</th>
                                </tr>
                            </thead>
                            <tbody>
                                {filas_html}
                            </tbody>
                        </table>

                        <div style="margin-top: 25px; padding: 12px; background-color: #f0fdf4; border-left: 4px solid #16a34a; font-size: 12px; color: #14532d;">
                            <strong>Nota HSEQ:</strong> Optimizar la capacidad de carga reduce costos operativos y huella de carbono. Valores por debajo del 80% pueden requerir revisión de rutas.
                        </div>
                    </div>
                    <div style="background-color: #f8f9fa; padding: 15px; text-align: center; border-top: 1px solid #eee;">
                        <p style="margin: 0; color: #999; font-size: 11px;">Enviado automáticamente por <strong>BQA-ONE System</strong></p>
                    </div>
                </div>
            </body>
            </html>
            """

            if email_user and email_pass:
                try:
                    msg = MIMEMultipart()
                    msg["Subject"] = f"📊 Reporte Logística: {nombre_empresa} - {ayer.strftime('%d/%m/%Y')}"
                    msg["From"] = email_user
                    msg["To"] = ", ".join(destinatarios)
                    msg.attach(MIMEText(cuerpo_correo, "html", "utf-8"))

                    with smtplib.SMTP(email_host, email_port) as server:
                        server.starttls()
                        server.login(email_user, email_pass)
                        server.sendmail(email_user, destinatarios, msg.as_string())
                except Exception as e:
                    print(f"Error enviando correo a {nombre_empresa}: {str(e)}")
    finally:
        cur.close()

    return jsonify({"success": True, "message": "Cron ejecutado. Correos enviados."})