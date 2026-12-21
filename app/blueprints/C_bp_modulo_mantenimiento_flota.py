# MÓDULO: FLOTA-CARGA | SUBMÓDULO: MANTENIMIENTO_FLOTA | CONDICIÓN: OPCIONAL | TIPO: 2
# app/blueprints/C_bp_modulo_mantenimiento_flota.py
import json
import time
import calendar
import unicodedata
from datetime import datetime, timedelta, date
from functools import wraps

import MySQLdb
import MySQLdb.cursors
from flask import (
    Blueprint, render_template, session, redirect, url_for,
    flash, request, jsonify, current_app
)
from app import mysql
from app.utils import (
    login_required_custom,
    empresa_tiene_paquete_activo,
    admin_operaciones_tiene_controlador
)

bp_modulo_mantenimiento_flota = Blueprint(
    'mantenimiento_flota',
    __name__,
    url_prefix='/mantenimiento_flota'
)


# ==============================================================================
# HELPERS DE CONCURRENCIA Y DETECCIÓN DE SOLICITUDES API
# ==============================================================================
def _es_error_concurrencia(err):
    if isinstance(err, MySQLdb.OperationalError) and err.args and err.args[0] in (1213, 1205):
        return True
    txt = str(err).lower()
    return ('1213' in txt) or ('1205' in txt) or ('deadlock' in txt) or ('lock wait timeout' in txt)


def _es_solicitud_api_mant_flota():
    return (
        request.path.startswith('/mantenimiento_flota/api/')
        or request.path.startswith('/api/')
        or request.is_json
        or request.headers.get('X-Requested-With') == 'XMLHttpRequest'
    )


def _obtener_empresa_id_sesion():
    return str(session.get('empresa_id') or session.get('nit') or '').strip()


# ==============================================================================
# MIDDLEWARE DE AUTORIZACIÓN MULTICAPA (PAQUETE FLOTA-CARGA + ROL GRANULAR)
# ==============================================================================
def mantenimiento_flota_required(f):
    """
    Valida en dos capas desacopladas de tipo_empresa:
    1. Capa Inquilino (Plug & Play): Que la empresa tenga activo el paquete SaaS
       'FLOTA-CARGA' (o submódulo compatible 'mantenimiento_flota'), respetando
       el bypass corporativo del Super-Tenant 901811727.
    2. Capa Rol Operativo y Permiso Granular:
       - Perfiles directos autorizados: controlador_mantenimiento_flota,
         controlador_mantenimiento_flotacarga, mantenimiento_flotacarga,
         controlador_flotacarga, gestor_flotacarga, controlador_transportecarga,
         controlador_pesv y admin_general.
       - Perfil administrador_operaciones: ÚNICAMENTE si posee habilitado el
         switch granular 'controlador_mantenimiento_flota' en su sesión.
       - Perfiles corporativos autorizados del Super-Tenant 901811727.
    """
    @wraps(f)
    def decorated_function(*args, **kwargs):
        perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()
        tipo_empresa = str(session.get('tipo_empresa') or '').strip().lower()
        empresa_id = _obtener_empresa_id_sesion()

        # 1. Validación de Paquete SaaS Plug & Play ('FLOTA-CARGA')
        if not (empresa_tiene_paquete_activo('FLOTA-CARGA') or empresa_tiene_paquete_activo('mantenimiento_flota')):
            msg_pkg = 'Acceso denegado: Su empresa no tiene activo el paquete FLOTA-CARGA / Mantenimiento de Flota.'
            if _es_solicitud_api_mant_flota():
                return jsonify({"success": False, "status": "error", "error": msg_pkg, "message": msg_pkg}), 403
            flash(msg_pkg, 'danger')
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('panel_principal'))

        # 2. Validación de Rol Operativo o Permiso Granular de Usuario
        es_corporativo = (empresa_id == '901811727' or 'webmaster' in tipo_empresa)
        perfiles_corporativos = {
            'gerente_bqa',
            'webmaster',
            'webmaster_admin',
            'webmaster_baqone',
            'admin_general',
            'controlador_mantenimiento_flota',
            'controlador_mantenimiento_flotacarga',
            'mantenimiento_flotacarga',
            'controlador_flotacarga',
            'gestor_flotacarga',
            'controlador_transportecarga',
            'controlador_pesv'
        }
        perfiles_directos = {
            'controlador_mantenimiento_flota',
            'controlador_mantenimiento_flotacarga',
            'mantenimiento_flotacarga',
            'controlador_flotacarga',
            'gestor_flotacarga',
            'controlador_transportecarga',
            'controlador_pesv',
            'admin_general'
        }

        autorizado = False
        if es_corporativo and perfil in perfiles_corporativos:
            autorizado = True
        elif perfil in perfiles_directos:
            autorizado = True
        elif perfil == 'administrador_operaciones' and admin_operaciones_tiene_controlador('controlador_mantenimiento_flota'):
            autorizado = True

        if not autorizado:
            msg_rol = 'Acceso denegado: Se requiere permiso de Controlador de Mantenimiento de Flota.'
            if _es_solicitud_api_mant_flota():
                return jsonify({"success": False, "status": "error", "error": msg_rol, "message": msg_rol}), 403
            flash(msg_rol, 'danger')
            if perfil == 'administrador_operaciones':
                return redirect('/hub_operaciones/dashboard')
            return redirect(url_for('retorno_hub_universal'))

        return f(*args, **kwargs)
    return decorated_function


# ==============================================================================
# CATÁLOGO TÉCNICO DE 18 TIPOLOGÍAS + MARCO PESV (EN current_app.config - LEY 2)
# ==============================================================================
def _obtener_meses_es():
    meses_default = {
        1: 'Enero', 2: 'Febrero', 3: 'Marzo', 4: 'Abril',
        5: 'Mayo', 6: 'Junio', 7: 'Julio', 8: 'Agosto',
        9: 'Septiembre', 10: 'Octubre', 11: 'Noviembre', 12: 'Diciembre'
    }
    return current_app.config.setdefault('BQA_MANT_MESES_ES', meses_default)


def _construir_rutinas_equipo_frio():
    return [
        {
            'codigo': 'FRIO_ANTICORROSIVO',
            'nombre': 'Protección anticorrosiva de mecanismos de control (Equipo de Frío)',
            'sistema': 'Unidad de Refrigeración (Termo)',
            'rango_km': 'Según operación del termo',
            'rango_tiempo': 'Cada 60 días (2 meses)',
            'frecuencia_km': None,
            'frecuencia_dias': 60,
            'descripcion': 'Aplicar inhibidor de corrosión en mecanismos de control, registradores, limpieza de desagües y verificación de sellos de puertas del furgón isotérmico (Carrier / Thermo King).'
        },
        {
            'codigo': 'FRIO_SERVICIO_A',
            'nombre': 'Servicio A / Inspección intermedia del Termo (1.000 h)',
            'sistema': 'Unidad de Refrigeración (Termo)',
            'rango_km': 'Cada 1.000 horas de termo',
            'rango_tiempo': 'Cada 6 meses',
            'frecuencia_km': None,
            'frecuencia_dias': 180,
            'descripcion': 'Revisión de tensión de correas, filtro secador, mirilla de refrigerante, ventiladores de evaporador/condensador y limpieza de serpentines (Thermo King T-Series / Precedent).'
        },
        {
            'codigo': 'FRIO_SERVICIO_B',
            'nombre': 'Servicio B / PM Completo del Termo (2.000 h)',
            'sistema': 'Unidad de Refrigeración (Termo)',
            'rango_km': 'Cada 2.000 a 3.000 horas de termo',
            'rango_tiempo': 'Cada 24 meses',
            'frecuencia_km': None,
            'frecuencia_dias': 730,
            'descripcion': 'Cambio completo de aceite del motor diésel del equipo de frío y reemplazo de filtros de aceite, aire y combustible; verificación de inyectores.'
        },
        {
            'codigo': 'FRIO_SERVICIO_C_ELC',
            'nombre': 'Servicio C Mayor del Termo y Refrigerante ELC',
            'sistema': 'Unidad de Refrigeración (Termo)',
            'rango_km': '4.000 h (Servicio C) / 12.000 h (ELC)',
            'rango_tiempo': 'Cada 48 a 60 meses',
            'frecuencia_km': None,
            'frecuencia_dias': 1460,
            'descripcion': 'Mantenimiento mayor integral del sistema autónomo de refrigeración y reemplazo programado de refrigerante de vida extendida (ELC).'
        }
    ]


def _obtener_catalogo_sugerido():
    if 'BQA_MANT_CATALOGO_SUGERIDO_V2' in current_app.config:
        return current_app.config['BQA_MANT_CATALOGO_SUGERIDO_V2']

    rutinas_frio = _construir_rutinas_equipo_frio()

    rutinas_c2_sencilla = [
        {
            'codigo': 'C2S_BASICO',
            'nombre': 'Mantenimiento básico (aceite de motor, filtro y niveles)',
            'sistema': 'Condiciones Mecánicas Básicas',
            'rango_km': 'Cada 5.000 a 10.000 km',
            'rango_tiempo': 'Cada 3 a 6 meses',
            'frecuencia_km': 5000,
            'frecuencia_dias': 90,
            'descripcion': 'Cambio de aceite 15W-40 y filtro de aceite, revisión integral de niveles, fugas visibles y puntos básicos del chasis (Hino 300 / Chevrolet NPR).'
        },
        {
            'codigo': 'C2S_CORREAS_FRENOS',
            'nombre': 'Inspección de correa de accesorios y sistema de frenos',
            'sistema': 'Sistema de Frenos y Mandos',
            'rango_km': 'Cada 10.000 km',
            'rango_tiempo': 'Cada 6 meses',
            'frecuencia_km': 10000,
            'frecuencia_dias': 180,
            'descripcion': 'Verificación de tensión o fisuras en correa de accesorios, espesor de pastillas/bandas, estanqueidad y niveles del circuito de frenado.'
        },
        {
            'codigo': 'C2S_INTERMEDIO',
            'nombre': 'Mantenimiento intermedio (filtros aire/ACPM y enfriamiento)',
            'sistema': 'Condiciones Mecánicas Básicas',
            'rango_km': 'Cada 20.000 km',
            'rango_tiempo': 'Cada 6 a 12 meses',
            'frecuencia_km': 20000,
            'frecuencia_dias': 180,
            'descripcion': 'Cambio de filtro de aire y filtro de combustible diésel; inspección de enfriamiento, inyección, suspensión y terminales de dirección.'
        },
        {
            'codigo': 'C2S_COMPLETO',
            'nombre': 'Mantenimiento completo (caja, diferencial trasero y radiador)',
            'sistema': 'Transmisión y Tren Motriz',
            'rango_km': 'Cada 40.000 a 60.000 km',
            'rango_tiempo': 'Cada 12 meses',
            'frecuencia_km': 40000,
            'frecuencia_dias': 365,
            'descripcion': 'Cambio de aceite de caja de velocidades y diferencial trasero, limpieza de radiador/refrigerante y revisión de precalentamiento.'
        }
    ]

    rutinas_c2_pacha = [
        {
            'codigo': 'C2P_ACEITE',
            'nombre': 'Cambio de aceite de motor y filtro (C2 Pacha)',
            'sistema': 'Condiciones Mecánicas Básicas',
            'rango_km': '5.000–10.000 km (Hino/Chev) | 24.000 km (Clase 6)',
            'rango_tiempo': 'Cada 3 a 6 meses',
            'frecuencia_km': 7500,
            'frecuencia_dias': 90,
            'descripcion': 'Sustitución de aceite y filtro de motor según severidad operativa, control de presión homogénea y torque de espárragos en pacha trasera.'
        },
        {
            'codigo': 'C2P_ENGRASE',
            'nombre': 'Engrase de chasis y puntos de lubricación',
            'sistema': 'Suspensión y Llantas',
            'rango_km': 'Cada 16.000 a 24.000 km',
            'rango_tiempo': 'Cada 3 meses',
            'frecuencia_km': 16000,
            'frecuencia_dias': 90,
            'descripcion': 'Lubricación de pines de suspensión, terminales de dirección y ajustadores de freno en chasis de 2 ejes con rueda gemela.'
        },
        {
            'codigo': 'C2P_INTERMEDIO',
            'nombre': 'Mantenimiento intermedio (filtros de aire y combustible)',
            'sistema': 'Condiciones Mecánicas Básicas',
            'rango_km': 'Cada 20.000 km',
            'rango_tiempo': 'Cada 6 a 12 meses',
            'frecuencia_km': 20000,
            'frecuencia_dias': 180,
            'descripcion': 'Reemplazo de filtros de combustible y aire del motor; revisión de enfriamiento, muelles y geometría de dirección.'
        },
        {
            'codigo': 'C2P_FRENOS_ROTACION',
            'nombre': 'Inspección de frenos de aire y rotación de las 6 llantas',
            'sistema': 'Sistema de Frenos y Mandos',
            'rango_km': 'Cada 40.000 a 48.000 km',
            'rango_tiempo': 'Cada 6 meses',
            'frecuencia_km': 40000,
            'frecuencia_dias': 180,
            'descripcion': 'Medición de desgaste de bandas (límite 4/32"), tambores, carrera de vástagos de cámaras y rotación técnica entre gemelas y direccionales.'
        },
        {
            'codigo': 'C2P_CAJA_DIF',
            'nombre': 'Cambio de aceite de transmisión y diferencial trasero',
            'sistema': 'Transmisión y Tren Motriz',
            'rango_km': '40.000 a 80.000 km (AMT: 160.000 km)',
            'rango_tiempo': 'Cada 12 meses (AMT: 24 meses)',
            'frecuencia_km': 40000,
            'frecuencia_dias': 365,
            'descripcion': 'Drenaje y recambio de valvulina en caja de cambios y diferencial trasero según norma GL4/GL5 del fabricante.'
        },
        {
            'codigo': 'C2P_SECADOR_DEF',
            'nombre': 'Secador de aire (cartucho desecante), DEF y aditivos refrigerante',
            'sistema': 'Sistema de Frenos y Mandos',
            'rango_km': 'Cada 160.000 km',
            'rango_tiempo': 'Cada 12 meses',
            'frecuencia_km': 160000,
            'frecuencia_dias': 365,
            'descripcion': 'Reemplazo del cartucho desecante del secador neumático, servicio al filtro dosificador DEF y control de aditivos SCA.'
        },
        {
            'codigo': 'C2P_DPF_REFRIG',
            'nombre': 'Limpieza de filtro DPF y cambio total de refrigerante',
            'sistema': 'Condiciones Mecánicas Básicas',
            'rango_km': 'DPF: 240.000 km | Refrigerante: 480.000 km',
            'rango_tiempo': 'Cada 36 meses (3 años)',
            'frecuencia_km': 240000,
            'frecuencia_dias': 1095,
            'descripcion': 'Limpieza de cenizas/hollín del filtro de partículas DPF y purga completa del circuito de refrigeración.'
        }
    ]

    rutinas_c3 = [
        {
            'codigo': 'C3_ENGRASE_TANDEM',
            'nombre': 'Engrase de chasis y cardán interaxial del doble troque',
            'sistema': 'Transmisión y Tren Motriz',
            'rango_km': 'Severo: 8.000–16.000 km | Normal: 24.000–40.000 km',
            'rango_tiempo': 'Cada 1 a 3 meses',
            'frecuencia_km': 10000,
            'frecuencia_dias': 60,
            'descripcion': 'Lubricación de pivotes, crucetas de cardán interaxial, suspensión tándem y ajustadores automáticos de freno.'
        },
        {
            'codigo': 'C3_DIFERENCIALES_ROTACION',
            'nombre': 'Nivel de diferenciales tándem, sellos de cubo y rotación 10 llantas',
            'sistema': 'Suspensión y Llantas',
            'rango_km': 'Chequeo ejes: 16.000 km | Rotación: 32.000–80.000 km',
            'rango_tiempo': 'Cada 3 a 6 meses',
            'frecuencia_km': 16000,
            'frecuencia_dias': 90,
            'descripcion': 'Verificar nivel en ambos diferenciales del doble troque, respiraderos, retenedores de cubo, prueba de traba interdiferencial y rotación.'
        },
        {
            'codigo': 'C3_FRENOS_AIRE',
            'nombre': 'Inspección de frenos de aire (delantero y tándem trasero)',
            'sistema': 'Sistema de Frenos y Mandos',
            'rango_km': 'Severo: 19.300–24.000 km | Normal: 40.000 km',
            'rango_tiempo': 'Cada 3 a 6 meses',
            'frecuencia_km': 20000,
            'frecuencia_dias': 90,
            'descripcion': 'Control de carrera de vástagos, tambores/discos y reemplazo oportuno de bandas (6/32" vocacional, 4/32" carretera).'
        },
        {
            'codigo': 'C3_ACEITE_MOTOR',
            'nombre': 'Cambio de aceite de motor pesado y filtración completa',
            'sistema': 'Condiciones Mecánicas Básicas',
            'rango_km': 'Severo: 24.000–40.000 km | Normal: 48.000–80.000 km',
            'rango_tiempo': 'Cada 6 a 12 meses',
            'frecuencia_km': 25000,
            'frecuencia_dias': 180,
            'descripcion': 'Cambio de aceite y filtros de motor/combustible (Cummins, PACCAR, Detroit) ajustado a severidad topográfica colombiana.'
        },
        {
            'codigo': 'C3_ACEITE_CAJA',
            'nombre': 'Cambio de aceite de caja de velocidades (Manual / AMT)',
            'sistema': 'Transmisión y Tren Motriz',
            'rango_km': 'Manual: 40.000–80.000 km | AMT: 80.000–160.000 km',
            'rango_tiempo': 'Cada 12 a 24 meses',
            'frecuencia_km': 45000,
            'frecuencia_dias': 365,
            'descripcion': 'Sustitución de lubricante sintético/mineral y filtro de transmisión principal conforme a especificación del fabricante.'
        },
        {
            'codigo': 'C3_SECADOR_DEF',
            'nombre': 'Secador de aire (desecante), sistema DEF e insp. refrigerante',
            'sistema': 'Sistema de Frenos y Mandos',
            'rango_km': 'Severo: 80.000 km | Normal: 160.000 km',
            'rango_tiempo': 'Cada 6 a 12 meses',
            'frecuencia_km': 80000,
            'frecuencia_dias': 180,
            'descripcion': 'Sustitución de unidad desecante de aire, mantenimiento al sistema DEF/Urea y prueba físico-química de refrigerante.'
        },
        {
            'codigo': 'C3_CAMBIO_DIFERENCIALES',
            'nombre': 'Cambio de aceite de ambos diferenciales (doble troque)',
            'sistema': 'Transmisión y Tren Motriz',
            'rango_km': 'Severo: 240.000 km | Normal: 400.000 km',
            'rango_tiempo': 'Cada 24 a 36 meses',
            'frecuencia_km': 240000,
            'frecuencia_dias': 730,
            'descripcion': 'Drenaje en caliente de los dos diferenciales tándem, limpieza de tapón magnético y reemplazo/limpieza de respiraderos.'
        },
        {
            'codigo': 'C3_DPF_VALVULAS',
            'nombre': 'Limpieza de DPF, calibración de válvulas y cambio refrigerante',
            'sistema': 'Condiciones Mecánicas Básicas',
            'rango_km': 'DPF: 120.000–320.000 km | Válvulas: 240.000 km',
            'rango_tiempo': 'Cada 24 a 36 meses',
            'frecuencia_km': 120000,
            'frecuencia_dias': 730,
            'descripcion': 'Descontaminación térmica/neumática del DPF, reglaje de válvulas e inyectores y renovación total del refrigerante.'
        }
    ]

    rutinas_c4 = [
        {
            'codigo': 'C4_ENGRASE_4KINGPIN',
            'nombre': 'Engrase integral (4 kingpins, doble varillaje direccional y tándem)',
            'sistema': 'Dirección y Suspensión',
            'rango_km': 'Severo: 8.000–16.000 km | Normal: 24.000 km',
            'rango_tiempo': 'Cada 1 a 3 meses',
            'frecuencia_km': 10000,
            'frecuencia_dias': 45,
            'descripcion': 'Lubricación de los 4 bujes de kingpin, rodamientos axiales, doble varillaje de dirección, cilindro auxiliar y tándem trasero.'
        },
        {
            'codigo': 'C4_HOLGURA_DIRECCION',
            'nombre': 'Holgura de kingpins, muñones y apriete de chavetas (drawkeys)',
            'sistema': 'Dirección y Suspensión',
            'rango_km': 'Cada 16.000 a 40.000 km',
            'rango_tiempo': 'Cada 3 a 6 meses',
            'frecuencia_km': 16000,
            'frecuencia_dias': 90,
            'descripcion': 'Medición de juego axial en muñones (spindles), torque de drawkeys, abrazaderas de draglink y tuerca del brazo Pitman (Meritor/Dana).'
        },
        {
            'codigo': 'C4_FRENOS_4EJES',
            'nombre': 'Inspección de frenos neumáticos en los 4 ejes (8 conjuntos)',
            'sistema': 'Sistema de Frenos y Mandos',
            'rango_km': 'Cada 19.300 a 24.000 km',
            'rango_tiempo': 'Cada 3 meses',
            'frecuencia_km': 20000,
            'frecuencia_dias': 90,
            'descripcion': 'Verificación de carrera de vástagos, sensores ABS por rueda y reemplazo anticipado de bandas a 6/32" en servicio vocacional.'
        },
        {
            'codigo': 'C4_ACEITE_VOCACIONAL',
            'nombre': 'Cambio de aceite de motor y filtros (Clase 8 Vocacional)',
            'sistema': 'Condiciones Mecánicas Básicas',
            'rango_km': 'Cada 24.000 a 32.000 km',
            'rango_tiempo': 'Cada 6 meses',
            'frecuencia_km': 24000,
            'frecuencia_dias': 180,
            'descripcion': 'Drenaje de aceite de motor y cambio de filtros con intervalo reducido por alto peso bruto vehicular y trabajo severo.'
        },
        {
            'codigo': 'C4_ALINEACION_12LLANTAS',
            'nombre': 'Alineación geométrica multi-eje (4 ejes) y rotación 12 llantas',
            'sistema': 'Suspensión y Llantas',
            'rango_km': 'Cada 32.000 km',
            'rango_tiempo': 'Rotación: 3–6 meses | Alineación: 12 meses',
            'frecuencia_km': 32000,
            'frecuencia_dias': 180,
            'descripcion': 'Sincronización geométrica entre los dos ejes delanteros direccionales y rotación de las 12 ruedas para evitar arrastre lateral.'
        },
        {
            'codigo': 'C4_HIDRAULICO_CAJA_DPF',
            'nombre': 'Aceite/filtro dirección hidráulica, transmisión, diferenciales y DPF',
            'sistema': 'Transmisión y Tren Motriz',
            'rango_km': 'Caja: 45.000 km | DPF: 120.000 km | Dif: 240.000 km',
            'rango_tiempo': 'Cada 12 a 24 meses',
            'frecuencia_km': 45000,
            'frecuencia_dias': 365,
            'descripcion': 'Renovación de fluido y filtro del depósito hidráulico reforzado, aceite de caja y control programado de diferenciales y DPF.'
        }
    ]

    rutinas_c3_s2 = [
        {
            'codigo': 'C3S2_QUINTA_RUEDA',
            'nombre': 'Engrase de chasis, quinta rueda, galga kingpin y ajustadores tráiler S2',
            'sistema': 'Quinta Rueda y Acoplamiento',
            'rango_km': 'Cada 16.000 a 24.000 km (hasta 40.000 km)',
            'rango_tiempo': 'Cada 3 meses',
            'frecuencia_km': 20000,
            'frecuencia_dias': 90,
            'descripcion': 'Lubricación de plato y mordazas de quinta rueda con grasa NLGI #2, medición de desgaste de kingpin con galga y engrase del tráiler (TMC 603B).'
        },
        {
            'codigo': 'C3S2_FRENOS_CONJUNTO',
            'nombre': 'Inspección de frenos neumáticos (cabezote y 2 ejes tráiler S2)',
            'sistema': 'Sistema de Frenos y Mandos',
            'rango_km': 'Severo: 24.000 km | Normal: 40.000 km',
            'rango_tiempo': 'Cada 3 a 6 meses',
            'frecuencia_km': 24000,
            'frecuencia_dias': 90,
            'descripcion': 'Medición de carrera de vástagos, espesor de bandas, mangueras/acoples glad-hands, válvulas y ABS del cabezote y semirremolque.'
        },
        {
            'codigo': 'C3S2_CUBOS_ROTACION',
            'nombre': 'Cubos en baño de aceite, rotación 18 llantas y alineación',
            'sistema': 'Suspensión y Llantas',
            'rango_km': 'Severo: 32.000 km | Normal: 80.000 km',
            'rango_tiempo': 'Cada 6 a 12 meses',
            'frecuencia_km': 32000,
            'frecuencia_dias': 180,
            'descripcion': 'Revisión de nivel y sellos en cubos húmedos (oil bath hubs) de tráiler y tracción, rotación de las 18 llantas y alineación de ejes.'
        },
        {
            'codigo': 'C3S2_MOTOR_FILTROS',
            'nombre': 'Cambio de aceite de motor y filtros de combustible (Cabezote Clase 8)',
            'sistema': 'Condiciones Mecánicas Básicas',
            'rango_km': 'Severo/Montaña: 40.000 km | Carretera: 64.000–80.000 km',
            'rango_tiempo': 'Cada 6 a 12 meses',
            'frecuencia_km': 40000,
            'frecuencia_dias': 180,
            'descripcion': 'Cambio de aceite de motor y reemplazo de filtros de combustible primario/secundario con purga eléctrica (Cummins X15 / MX-13 / DD15).'
        },
        {
            'codigo': 'C3S2_SECADOR_DEF_AHI',
            'nombre': 'Secador de aire, sistema DEF, dirección hidráulica y 7.° inyector AHI',
            'sistema': 'Condiciones Mecánicas Básicas',
            'rango_km': 'Cada 160.000 a 240.000 km',
            'rango_tiempo': 'Cada 12 meses',
            'frecuencia_km': 160000,
            'frecuencia_dias': 365,
            'descripcion': 'Cambio de cartucho desecante, filtro DEF, fluido/filtro de dirección hidráulica y limpieza del inyector dosificador AHI.'
        },
        {
            'codigo': 'C3S2_MAYOR_TREN',
            'nombre': 'Aceite transmisión/diferenciales, limpieza DPF y reglaje válvulas',
            'sistema': 'Transmisión y Tren Motriz',
            'rango_km': '160.000 a 400.000 km',
            'rango_tiempo': 'Cada 24 a 36 meses',
            'frecuencia_km': 200000,
            'frecuencia_dias': 730,
            'descripcion': 'Renovación de lubricantes en caja AMT/manual y tándem motriz, limpieza de cenizas DPF y calibración de válvulas.'
        }
    ]

    rutinas_c3_s3 = list(rutinas_c3_s2) + [
        {
            'codigo': 'C3S3_TRIDEM_ESTRUCTURAL',
            'nombre': 'Inspección estructural, anclajes, bolsas y cubos del tridem S3 (22 llantas)',
            'sistema': 'Carrocería y Estructura',
            'rango_km': 'Cada 24.000 a 40.000 km',
            'rango_tiempo': 'Cada 3 a 6 meses',
            'frecuencia_km': 24000,
            'frecuencia_dias': 90,
            'descripcion': 'Revisión de fisuras en soldaduras por esfuerzo torsional del tridem, peralte de vigas, pernos U, válvula de eje retráctil y 6 cámaras/cubos del S3.'
        }
    ]

    catalogo = {
        'TRANSVERSAL': {
            'nombre': 'Normativo Transversal PESV / Servicio Público (Colombia)',
            'grupo': 'Marco Legal Transversal',
            'rutinas': [
                {
                    'codigo': 'PESV_BIMENSUAL_315',
                    'nombre': 'Revisión preventiva bimensual documentada (Res. 315 de 2013)',
                    'sistema': 'Auditoría Preventiva PESV',
                    'rango_km': 'Independiente del kilometraje',
                    'rango_tiempo': 'Cada 2 meses (bimensual)',
                    'frecuencia_km': None,
                    'frecuencia_dias': 60,
                    'descripcion': 'Inspección técnico-preventiva obligatoria para servicio público terrestre automotor con registro en ficha de mantenimiento (Res. 315/2013 y Paso 17 PESV).'
                },
                {
                    'codigo': 'PESV_RTM_ANUAL',
                    'nombre': 'Preparación y Revisión Técnico-Mecánica y de Emisiones (RTM)',
                    'sistema': 'Auditoría Preventiva PESV',
                    'rango_km': 'Independiente del kilometraje',
                    'rango_tiempo': 'Cada 12 meses (según matrícula)',
                    'frecuencia_km': None,
                    'frecuencia_dias': 365,
                    'descripcion': 'Alistamiento previo de gases, frenos, suspensión y luces e inspección anual certificada en CDA bajo NTC 5375 / Ley 2294 de 2023.'
                }
            ]
        },
        'AUTOMOVIL': {
            'nombre': '1. Automóvil (Transporte capacidad reducida)',
            'grupo': 'Livianos y Colectivos',
            'rutinas': [
                {
                    'codigo': 'AUTO_INICIAL',
                    'nombre': 'Revisión inicial de asentamiento (vehículo nuevo)',
                    'sistema': 'Condiciones Mecánicas Básicas',
                    'rango_km': '1.000 a 2.500 km',
                    'rango_tiempo': '1 a 3 meses',
                    'frecuencia_km': 1000,
                    'frecuencia_dias': 30,
                    'descripcion': 'Inspección inicial de asentamiento y ajuste general en vehículos recién incorporados.'
                },
                {
                    'codigo': 'AUTO_ACEITE',
                    'nombre': 'Cambio de aceite de motor, filtro e inspección multipunto',
                    'sistema': 'Condiciones Mecánicas Básicas',
                    'rango_km': 'Cada 5.000 km (mineral/semi) o 10.000 km (sintético)',
                    'rango_tiempo': 'Cada 6 a 12 meses',
                    'frecuencia_km': 5000,
                    'frecuencia_dias': 180,
                    'descripcion': 'Cambio de aceite y filtro de motor, revisión de niveles, fugas, correas visibles, estado de batería y alumbrado.'
                },
                {
                    'codigo': 'AUTO_ALINEACION',
                    'nombre': 'Alineación, balanceo y rotación de llantas',
                    'sistema': 'Suspensión y Llantas',
                    'rango_km': 'Cada 10.000 km',
                    'rango_tiempo': 'Cada 6 a 12 meses',
                    'frecuencia_km': 10000,
                    'frecuencia_dias': 180,
                    'descripcion': 'Alineación de dirección, balanceo dinámico y rotación de las 4 ruedas para desgaste uniforme.'
                },
                {
                    'codigo': 'AUTO_FRENOS',
                    'nombre': 'Revisión de sistema de frenos (pastillas, discos y bandas)',
                    'sistema': 'Sistema de Frenos y Mandos',
                    'rango_km': 'Cada 10.000 a 20.000 km',
                    'rango_tiempo': 'Cada 12 meses',
                    'frecuencia_km': 10000,
                    'frecuencia_dias': 365,
                    'descripcion': 'Medición de espesor de pastillas, discos y campanas; limpieza y graduación del freno de estacionamiento.'
                },
                {
                    'codigo': 'AUTO_FILTROS_AIRE',
                    'nombre': 'Cambio de filtro de aire del motor y filtro de cabina',
                    'sistema': 'Condiciones Mecánicas Básicas',
                    'rango_km': 'Cada 10.000 a 20.000 km',
                    'rango_tiempo': 'Cada 12 a 24 meses',
                    'frecuencia_km': 15000,
                    'frecuencia_dias': 365,
                    'descripcion': 'Sustitución de elemento filtrante de admisión de motor y antipolen de cabina (acortar en vías destapadas).'
                },
                {
                    'codigo': 'AUTO_LIQ_FRENOS',
                    'nombre': 'Cambio completo de líquido de frenos',
                    'sistema': 'Sistema de Frenos y Mandos',
                    'rango_km': '20.000 a 40.000 km',
                    'rango_tiempo': 'Cada 12 a 24 meses',
                    'frecuencia_km': 30000,
                    'frecuencia_dias': 365,
                    'descripcion': 'Purga y renovación del fluido higroscópico de frenos para prevenir pérdida de punto de ebullición por humedad.'
                },
                {
                    'codigo': 'AUTO_SINCRONIZACION',
                    'nombre': 'Sincronización, bujías y limpieza de inyectores',
                    'sistema': 'Condiciones Mecánicas Básicas',
                    'rango_km': '30.000 a 50.000 km',
                    'rango_tiempo': 'Cada 24 meses (referencial)',
                    'frecuencia_km': 30000,
                    'frecuencia_dias': 730,
                    'descripcion': 'Reemplazo de bujías, limpieza ultrasónica de inyectores, cuerpo de aceleración y escaneo de sensores.'
                },
                {
                    'codigo': 'AUTO_CAJA_REPARTICION',
                    'nombre': 'Aceite de caja/dirección y kit correa de repartición/accesorios',
                    'sistema': 'Transmisión y Tren Motriz',
                    'rango_km': '40.000 a 60.000 km',
                    'rango_tiempo': 'Cada 24 a 36 meses',
                    'frecuencia_km': 50000,
                    'frecuencia_dias': 1095,
                    'descripcion': 'Cambio de aceite de caja de velocidades, fluido hidráulico, correa de repartición, patines tensores y refrigerante.'
                }
            ]
        },
        'CAMIONETA_CAMPERO': {
            'nombre': '2. Camioneta y Campero (Uso mixto o 4x4)',
            'grupo': 'Livianos y Colectivos',
            'rutinas': [
                {
                    'codigo': 'CAM_ASENTAMIENTO',
                    'nombre': 'Revisión del primer mes (asentamiento 1.000 km)',
                    'sistema': 'Condiciones Mecánicas Básicas',
                    'rango_km': '1.000 a 1.200 km',
                    'rango_tiempo': '30 días',
                    'frecuencia_km': 1000,
                    'frecuencia_dias': 30,
                    'descripcion': 'Cambio inicial de aceite de motor, arandela de cárter e inspección de ajuste general (referencia Hilux/Fortuner).'
                },
                {
                    'codigo': 'CAM_BASICO_5K',
                    'nombre': 'Mantenimiento preventivo básico (aceite motor y filtro)',
                    'sistema': 'Condiciones Mecánicas Básicas',
                    'rango_km': 'Cada 5.000 km',
                    'rango_tiempo': 'Cada 6 meses',
                    'frecuencia_km': 5000,
                    'frecuencia_dias': 180,
                    'descripcion': 'Cambio de aceite de motor, filtro de aceite, empaque del tapón de cárter e inspección multipunto 4x2/4x4.'
                },
                {
                    'codigo': 'CAM_INTERMEDIO_10K',
                    'nombre': 'Servicio intermedio (alineación, balanceo y filtro de aire)',
                    'sistema': 'Suspensión y Llantas',
                    'rango_km': 'Cada 10.000 km',
                    'rango_tiempo': 'Cada 6 meses',
                    'frecuencia_km': 10000,
                    'frecuencia_dias': 180,
                    'descripcion': 'Alineación, balanceo, rotación de llantas, filtro de aire del motor y aditivo limpiador de inyectores.'
                },
                {
                    'codigo': 'CAM_DIESEL_20K',
                    'nombre': 'Servicio intermedio-mayor (filtro combustible diésel, cabina y frenos)',
                    'sistema': 'Sistema de Frenos y Mandos',
                    'rango_km': 'Cada 20.000 km',
                    'rango_tiempo': 'Cada 12 meses',
                    'frecuencia_km': 20000,
                    'frecuencia_dias': 365,
                    'descripcion': 'Sustitución de filtro de combustible diésel/trampa de agua, filtro de cabina y revisión integral de frenos.'
                },
                {
                    'codigo': 'CAM_MAYOR_4X4',
                    'nombre': 'Mantenimiento mayor 4x4 (transferencia, caja, diferenciales y líq. frenos)',
                    'sistema': 'Transmisión y Tren Motriz',
                    'rango_km': 'Cada 40.000 km',
                    'rango_tiempo': 'Cada 24 a 48 meses',
                    'frecuencia_km': 40000,
                    'frecuencia_dias': 730,
                    'descripcion': 'Cambio de aceite de caja de transferencia 4x4, transmisión, diferenciales delantero/trasero, dirección asistida y líquido de frenos.'
                },
                {
                    'codigo': 'CAM_REFRIGERANTE_60K',
                    'nombre': 'Servicio mayor extendido y refrigerante del motor',
                    'sistema': 'Condiciones Mecánicas Básicas',
                    'rango_km': 'Cada 60.000 km',
                    'rango_tiempo': 'Cada 24 a 36 meses',
                    'frecuencia_km': 60000,
                    'frecuencia_dias': 730,
                    'descripcion': 'Revisión/cambio de refrigerante del motor y fluido de transmisión automática según especificación.'
                }
            ]
        },
        'BUS_BUSETA_MICROBUS': {
            'nombre': '3. Bus, Buseta y Microbús (Transporte colectivo)',
            'grupo': 'Livianos y Colectivos',
            'rutinas': [
                {
                    'codigo': 'BUS_MOTOR_5K',
                    'nombre': 'Servicio de motor, filtración completa, correas y baterías',
                    'sistema': 'Condiciones Mecánicas Básicas',
                    'rango_km': 'Cada 5.000 a 10.000 km',
                    'rango_tiempo': 'Cada 3 meses',
                    'frecuencia_km': 5000,
                    'frecuencia_dias': 90,
                    'descripcion': 'Cambio de aceite y filtros, ajuste de tensión de correas y limpieza/sulfatación de bornes de baterías.'
                },
                {
                    'codigo': 'BUS_FRENOS_NEUMATICO',
                    'nombre': 'Control de frenos y válvulas del sistema neumático/hidráulico',
                    'sistema': 'Sistema de Frenos y Mandos',
                    'rango_km': 'Cada 15.000 a 20.000 km',
                    'rango_tiempo': 'Cada 2 meses',
                    'frecuencia_km': 15000,
                    'frecuencia_dias': 60,
                    'descripcion': 'Revisión de zapatas/bandas, discos, tambores, líquido de frenos y válvulas neumáticas de servicio y emergencia.'
                },
                {
                    'codigo': 'BUS_SUSPENSION_ENGRASE',
                    'nombre': 'Suspensión, dirección, bombonas de aire y engrase general',
                    'sistema': 'Suspensión y Llantas',
                    'rango_km': 'Cada 25.000 a 30.000 km',
                    'rango_tiempo': 'Cada 6 meses',
                    'frecuencia_km': 25000,
                    'frecuencia_dias': 180,
                    'descripcion': 'Engrase general, revisión de rótulas, alineación, cojines neumáticos/ballestas y amortiguadores.'
                },
                {
                    'codigo': 'BUS_CAJA_RETARDADOR_AA',
                    'nombre': 'Transmisión, diferencial, retardador, puertas, A/A y sistema incendio',
                    'sistema': 'Transmisión y Tren Motriz',
                    'rango_km': 'Cada 40.000 km',
                    'rango_tiempo': 'Cada 12 meses',
                    'frecuencia_km': 40000,
                    'frecuencia_dias': 365,
                    'descripcion': 'Cambio de aceite de caja y diferencial, revisión de retardador, mecanismos neumáticos de puertas, climatización A/A y extintores.'
                }
            ]
        },
        'C2_SENCILLA': {
            'nombre': '4. Camión C2 (2 ejes - Llanta Trasera Sencilla)',
            'grupo': 'Camiones Rígidos',
            'rutinas': rutinas_c2_sencilla
        },
        'C2_SENCILLA_REFRIGERADO': {
            'nombre': '5. Camión C2 (2 ejes - Llanta Sencilla REFRIGERADO)',
            'grupo': 'Camiones Rígidos Refrigerados',
            'rutinas': rutinas_c2_sencilla + rutinas_frio
        },
        'C2_PACHA': {
            'nombre': '6. Camión C2 (2 ejes - Pacha Trasera)',
            'grupo': 'Camiones Rígidos',
            'rutinas': rutinas_c2_pacha
        },
        'C2_PACHA_REFRIGERADO': {
            'nombre': '7. Camión C2 (2 ejes - Pacha Trasera REFRIGERADO)',
            'grupo': 'Camiones Rígidos Refrigerados',
            'rutinas': rutinas_c2_pacha + rutinas_frio
        },
        'C3_DOBLETROQUE': {
            'nombre': '8. Camión C3 (3 ejes Doble Troque)',
            'grupo': 'Camiones Rígidos Pesados',
            'rutinas': rutinas_c3
        },
        'C3_DOBLETROQUE_REFRIGERADO': {
            'nombre': '9. Camión C3 (3 ejes Doble Troque REFRIGERADO)',
            'grupo': 'Camiones Rígidos Refrigerados',
            'rutinas': rutinas_c3 + rutinas_frio
        },
        'C4_CUATRO_EJES': {
            'nombre': '10. Camión C4 (4 ejes - 2 ejes direccionales)',
            'grupo': 'Camiones Rígidos Pesados',
            'rutinas': rutinas_c4
        },
        'C4_CUATRO_EJES_REFRIGERADO': {
            'nombre': '11. Camión C4 (4 ejes - 2 ejes direccionales REFRIGERADO)',
            'grupo': 'Camiones Rígidos Refrigerados',
            'rutinas': rutinas_c4 + rutinas_frio
        },
        'C3_S2': {
            'nombre': '12. Tractocamión C3-S2 (Cabezote 3 ejes + tráiler 2 ejes)',
            'grupo': 'Tractocamiones Articulados',
            'rutinas': rutinas_c3_s2
        },
        'C3_S2_REFRIGERADO': {
            'nombre': '13. Tractocamión C3-S2 (Cabezote 3 ejes + tráiler 2 ejes REFRIGERADO)',
            'grupo': 'Tractocamiones Refrigerados',
            'rutinas': rutinas_c3_s2 + rutinas_frio
        },
        'C3_S3': {
            'nombre': '14. Tractocamión C3-S3 (Cabezote 3 ejes + tráiler 3 ejes)',
            'grupo': 'Tractocamiones Articulados',
            'rutinas': rutinas_c3_s3
        },
        'C3_S3_REFRIGERADO': {
            'nombre': '15. Tractocamión C3-S3 (Cabezote 3 ejes + tráiler 3 ejes REFRIGERADO)',
            'grupo': 'Tractocamiones Refrigerados',
            'rutinas': rutinas_c3_s3 + rutinas_frio
        },
        'MOTO_MOTOCARRO': {
            'nombre': '16. Motocicleta, Motocarro y Mototriciclo',
            'grupo': 'Motos, ATV y Vocacionales',
            'rutinas': [
                {
                    'codigo': 'MOTO_CADENA_EJES',
                    'nombre': 'Lubricación/tensión de cadena (Moto) o engrase ejes motrices (Motocarro)',
                    'sistema': 'Transmisión y Tren Motriz',
                    'rango_km': 'Cada 500 km',
                    'rango_tiempo': 'Cada 15 a 30 días según uso',
                    'frecuencia_km': 500,
                    'frecuencia_dias': 30,
                    'descripcion': 'Limpieza, ajuste de holgura y lubricación de kit de arrastre o engrase de semiejes traseros en motocarros Bajaj/TVS.'
                },
                {
                    'codigo': 'MOTO_ACEITE_DIF',
                    'nombre': 'Cambio de aceite motor, limpieza filtro centrífugo/tamiz y diferencial',
                    'sistema': 'Condiciones Mecánicas Básicas',
                    'rango_km': '2.500 a 3.000 km (Motocarro) | 3.000 a 5.000 km (Moto)',
                    'rango_tiempo': 'Cada 2 a 6 meses',
                    'frecuencia_km': 2500,
                    'frecuencia_dias': 60,
                    'descripcion': 'Sustitución de aceite SAE 20W-50 JASO MA2, filtro/tamiz y valvulina de diferencial trasero en motocarro.'
                },
                {
                    'codigo': 'MOTO_FRENOS_VALVULAS',
                    'nombre': 'Frenos, holgura de válvulas, guayas y engrase general NLGI #2',
                    'sistema': 'Sistema de Frenos y Mandos',
                    'rango_km': 'Cada 2.500 a 5.000 km',
                    'rango_tiempo': 'Cada 2 meses (servicio público)',
                    'frecuencia_km': 2500,
                    'frecuencia_dias': 60,
                    'descripcion': 'Revisión de líquido DOT 3/4, bandas/pastillas, juego libre de clutch y acelerador, calibración de válvulas y brazo oscilante.'
                },
                {
                    'codigo': 'MOTO_AIRE_BUJIA',
                    'nombre': 'Reemplazo de filtro de aire, bujía, compresión y rotación llantas',
                    'sistema': 'Condiciones Mecánicas Básicas',
                    'rango_km': 'Cada 5.000 a 10.000 km',
                    'rango_tiempo': 'Cada 6 meses',
                    'frecuencia_km': 5000,
                    'frecuencia_dias': 180,
                    'descripcion': 'Cambio de elemento de aire, calibración/reemplazo de bujía, medición de compresión y rotación de 3 ruedas en motocarro.'
                }
            ]
        },
        'CUATRIMOTO': {
            'nombre': '17. Cuatrimoto (ATV / Todoterreno)',
            'grupo': 'Motos, ATV y Vocacionales',
            'rutinas': [
                {
                    'codigo': 'ATV_CADENA_AIRE',
                    'nombre': 'Lubricación de cadena y limpieza de filtro de aire (uso severo)',
                    'sistema': 'Condiciones Mecánicas Básicas',
                    'rango_km': '480 a 800 km (3 a 15 horas)',
                    'rango_tiempo': 'Cada 1 a 2 meses',
                    'frecuencia_km': 600,
                    'frecuencia_dias': 60,
                    'descripcion': 'Inspección y limpieza en seco de filtro de aire, nivel de refrigerante y tensión de cadena en operación off-road.'
                },
                {
                    'codigo': 'ATV_ACEITE_MOTOR',
                    'nombre': 'Cambio de aceite de motor y filtro (ATV)',
                    'sistema': 'Condiciones Mecánicas Básicas',
                    'rango_km': '800 km (severo 50 h) a 1.600 km (estándar 100 h)',
                    'rango_tiempo': 'Cada 6 meses',
                    'frecuencia_km': 1000,
                    'frecuencia_dias': 180,
                    'descripcion': 'Reemplazo conjunto de aceite y filtro de motor en ciclos de alta carga térmica a baja velocidad (Polaris / Can-Am / Yamaha).'
                },
                {
                    'codigo': 'ATV_CVT_GEARCASE',
                    'nombre': 'Correa CVT, frenos, rodamientos, aceite Gearcase/diferenciales y válvulas',
                    'sistema': 'Transmisión y Tren Motriz',
                    'rango_km': 'Cada 1.600 a 2.400 km (50 a 100 h)',
                    'rango_tiempo': 'Cada 12 meses',
                    'frecuencia_km': 1600,
                    'frecuencia_dias': 365,
                    'descripcion': 'Inspección de grietas/cristalización en correa CVT, limpieza de poleas, cambio de aceite de transmisión/diferenciales (contaminación por agua) y válvulas.'
                },
                {
                    'codigo': 'ATV_LIQUIDOS_AMORT',
                    'nombre': 'Cambio de líquido de frenos, refrigerante y servicio amortiguadores',
                    'sistema': 'Suspensión y Llantas',
                    'rango_km': 'Cada 8.000 a 12.000 km',
                    'rango_tiempo': 'Cada 24 meses',
                    'frecuencia_km': 8000,
                    'frecuencia_dias': 730,
                    'descripcion': 'Renovación de fluido de frenos, lavado del circuito refrigerante y reconstrucción/revisión de amortiguadores.'
                }
            ]
        },
        'VOLQUETA': {
            'nombre': '18. Volqueta (Ciclo Vocacional Severo y Sistema Hidráulico PTO)',
            'grupo': 'Motos, ATV y Vocacionales',
            'rutinas': [
                {
                    'codigo': 'VOL_SEMANAL_50H',
                    'nombre': 'Inspección semanal (frenos expuestos, indicador filtro hidráulico y aire)',
                    'sistema': 'Sistema Hidráulico y Volco',
                    'rango_km': 'Cada 50 horas de operación',
                    'rango_tiempo': 'Cada 7 días (semanal)',
                    'frecuencia_km': None,
                    'frecuencia_dias': 7,
                    'descripcion': 'Revisión de desgaste de frenos expuestos a lodo/polvo, indicador de restricción del filtro hidráulico, corte del gobernador de aire y baterías.'
                },
                {
                    'codigo': 'VOL_MENSUAL_TOLVA',
                    'nombre': 'Engrase de chasis, bisagras de tolva, cilindro telescópico y prueba de deriva',
                    'sistema': 'Sistema Hidráulico y Volco',
                    'rango_km': '8.000 a 16.000 km (100–250 h)',
                    'rango_tiempo': 'Cada 1 mes (30 días)',
                    'frecuencia_km': 8000,
                    'frecuencia_dias': 30,
                    'descripcion': 'Engrase de pivotes del volco (holgura menor a 5 mm), pines del cilindro, abrazaderas U, fisuras en tolva y prueba de deriva hidráulica.'
                },
                {
                    'codigo': 'VOL_ACEITE_PTO',
                    'nombre': 'Cambio de aceite motor/filtros e inspección de PTO y subchasis',
                    'sistema': 'Condiciones Mecánicas Básicas',
                    'rango_km': '9.600 a 14.500 km (acarreo corto) | 24.000 km (Clase 8)',
                    'rango_tiempo': 'Cada 3 meses',
                    'frecuencia_km': 10000,
                    'frecuencia_dias': 90,
                    'descripcion': 'Cambio de aceite y filtros en ciclo severo, revisión de vástagos/sellos del cilindro, crucetas de toma de fuerza (PTO) y torque del subchasis.'
                },
                {
                    'codigo': 'VOL_FILTROS_SECADOR',
                    'nombre': 'Filtros de combustible/aire, secador neumático y sistema DEF',
                    'sistema': 'Sistema de Frenos y Mandos',
                    'rango_km': 'Cada 40.000 km',
                    'rango_tiempo': 'Cada 6 meses',
                    'frecuencia_km': 40000,
                    'frecuencia_dias': 180,
                    'descripcion': 'Sustitución de filtros de admisión y ACPM, cartucho desecante del secador de aire, revisión DEF y rodamientos de rueda.'
                },
                {
                    'codigo': 'VOL_CAJA_HIDRAULICO',
                    'nombre': 'Transmisión, diferenciales y cambio de aceite/filtros hidráulicos',
                    'sistema': 'Sistema Hidráulico y Volco',
                    'rango_km': '40.000 a 80.000 km',
                    'rango_tiempo': 'Cada 12 meses',
                    'frecuencia_km': 40000,
                    'frecuencia_dias': 365,
                    'descripcion': 'Cambio de lubricante de caja, filtros y fluido del tanque hidráulico de basculación, seguro de compuerta y cintas retrorreflectivas.'
                },
                {
                    'codigo': 'VOL_DPF_MANGUERAS',
                    'nombre': 'Limpieza de filtro DPF, cambio de refrigerante y revisión mangueras alta presión',
                    'sistema': 'Condiciones Mecánicas Básicas',
                    'rango_km': '120.000 a 160.000 km',
                    'rango_tiempo': 'Cada 24 meses (mangueras cambio total a 72 meses)',
                    'frecuencia_km': 120000,
                    'frecuencia_dias': 730,
                    'descripcion': 'Limpieza anticipada de DPF por alto ralentí en obra, renovación de refrigerante y auditoría de fecha estampada en mangueras hidráulicas.'
                }
            ]
        },
        'PERSONALIZADA': {
            'nombre': 'Rutinas Personalizadas Creadas por la Empresa',
            'grupo': 'Personalizadas',
            'rutinas': []
        }
    }

    current_app.config['BQA_MANT_CATALOGO_SUGERIDO_V2'] = catalogo
    return catalogo


# ==============================================================================
# FUNCIONES AUXILIARES DE MAPEO, AUDITORÍA, TELEMETRÍA E HISTORIAL MAESTRA
# ==============================================================================
def _normalizar_texto(texto):
    if not texto:
        return ''
    sin_acentos = ''.join(
        c for c in unicodedata.normalize('NFD', str(texto))
        if unicodedata.category(c) != 'Mn'
    )
    return sin_acentos.upper().strip()


def _mapear_vehiculo_a_tipologia(tipo_raw, caja_raw=''):
    t = _normalizar_texto(tipo_raw)
    c = _normalizar_texto(caja_raw)
    combinado = f"{t} {c}"
    es_refrig = any(k in combinado for k in ['REFRIG', 'TERMO', 'FRIO', 'ISOTERM'])

    if 'VOLQUETA' in combinado or 'VOLCO' in combinado:
        return 'VOLQUETA'
    if 'CUATRIMOTO' in combinado or 'ATV' in combinado:
        return 'CUATRIMOTO'
    if 'MOTO' in combinado:
        return 'MOTO_MOTOCARRO'
    if 'C3-S3' in combinado or 'C3S3' in combinado:
        return 'C3_S3_REFRIGERADO' if es_refrig else 'C3_S3'
    if 'C3-S2' in combinado or 'C3S2' in combinado or 'TRACTO' in combinado or 'MUL' in combinado:
        return 'C3_S2_REFRIGERADO' if es_refrig else 'C3_S2'
    if 'C4' in combinado or 'CUATRO EJES' in combinado or '4 EJES' in combinado:
        return 'C4_CUATRO_EJES_REFRIGERADO' if es_refrig else 'C4_CUATRO_EJES'
    if 'C3' in combinado or 'DOBLETROQUE' in combinado or 'DOBLE TROQUE' in combinado:
        return 'C3_DOBLETROQUE_REFRIGERADO' if es_refrig else 'C3_DOBLETROQUE'
    if 'BUS' in combinado or 'MICROBUS' in combinado:
        return 'BUS_BUSETA_MICROBUS'
    if 'CAMIONETA' in combinado or 'CAMPERO' in combinado or 'PICKUP' in combinado or '4X4' in combinado:
        return 'CAMIONETA_CAMPERO'
    if 'AUTOMOVIL' in combinado or 'AUTO' in combinado or 'SEDAN' in combinado:
        return 'AUTOMOVIL'
    if 'C2' in combinado or 'NPR' in combinado or 'NQR' in combinado or 'TURBO' in combinado or 'CAMION' in combinado:
        if 'SENCILLA' in combinado or 'NKR' in combinado:
            return 'C2_SENCILLA_REFRIGERADO' if es_refrig else 'C2_SENCILLA'
        return 'C2_PACHA_REFRIGERADO' if es_refrig else 'C2_PACHA'

    return 'C2_PACHA_REFRIGERADO' if es_refrig else 'C2_PACHA'


def _resolver_url_volver_hub():
    empresa_id = _obtener_empresa_id_sesion()
    tipo_empresa = str(session.get('tipo_empresa') or '').strip().lower()
    perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()

    if perfil == 'administrador_operaciones':
        return '/hub_operaciones/dashboard'
    if empresa_id == '901811727' or 'webmaster' in tipo_empresa or perfil in ('webmaster', 'webmaster_admin', 'gerente_bqa'):
        return '/hub_administracion/dashboard'
    if perfil in (
        'gestor_flotacarga',
        'controlador_flotacarga',
        'controlador_transportecarga',
        'controlador_logistica',
        'controlador_pesv'
    ):
        return '/gestor_flota/hub_herramientas/'
    return '/hub_administracion/dashboard'


def _obtener_contexto_auditoria(cur):
    empresa_id = _obtener_empresa_id_sesion()
    empresa_nombre = str(session.get('empresa') or '').strip()
    usuario_nombre = str(session.get('nombre') or '').strip()
    cedula_usr = str(session.get('cedula') or '').strip()
    usuario_id = session.get('usuario_id')

    if (not cedula_usr or cedula_usr == 'N/A' or not usuario_nombre) and usuario_id and empresa_id:
        cur.execute(
            "SELECT nombre, cedula FROM usuarios WHERE id = %s AND empresa_id = %s LIMIT 1",
            (usuario_id, empresa_id)
        )
        row_u = cur.fetchone()
        if row_u:
            if not usuario_nombre:
                usuario_nombre = str(row_u.get('nombre') if isinstance(row_u, dict) else row_u[0] or '').strip()
            if not cedula_usr or cedula_usr == 'N/A':
                cedula_usr = str(row_u.get('cedula') if isinstance(row_u, dict) else row_u[1] or '').strip()

    if not empresa_nombre and empresa_id:
        cur.execute(
            "SELECT nombre_comercial FROM empresas WHERE nit = %s LIMIT 1",
            (empresa_id,)
        )
        row_e = cur.fetchone()
        if row_e:
            empresa_nombre = str(row_e.get('nombre_comercial') if isinstance(row_e, dict) else row_e[0] or '').strip()

    return {
        'empresa_id': empresa_id or '0',
        'empresa': empresa_nombre or 'Empresa BQA-ONE',
        'usuario': usuario_nombre or 'Controlador Mantenimiento',
        'cedula': cedula_usr or str(usuario_id or 'N/A').strip()
    }


def _registrar_auditoria_bqa(cur, ctx_aud, accion, detalle_dict):
    """
    Registra atómicamente cada mutación en la tabla oficial registro_operaciones_bqa_one
    cumpliendo estrictamente el esquema de la Ley 8.
    """
    payload = {'accion': accion}
    if isinstance(detalle_dict, dict):
        for k, v in detalle_dict.items():
            k_low = str(k).lower()
            if 'password' in k_low or 'clave' in k_low:
                payload[k] = '***PROTEGIDO***'
            elif isinstance(v, str) and (v.startswith('data:image') or len(v) > 4000):
                continue
            else:
                payload[k] = v
    else:
        payload['detalle'] = str(detalle_dict)

    cur.execute("""
        INSERT INTO registro_operaciones_bqa_one 
        (empresa, empresa_id, backend_emisor, backend, datos, usuario, cedula) 
        VALUES (%s, %s, %s, %s, %s, %s, %s)
    """, (
        ctx_aud['empresa'],
        ctx_aud['empresa_id'],
        'C_bp_modulo_mantenimiento_flota.py',
        'mantenimiento_flota',
        json.dumps(payload, ensure_ascii=False, default=str),
        ctx_aud['usuario'],
        ctx_aud['cedula']
    ))


def _tiene_columna_odo_virtual(cur):
    if not current_app.config.get('BQA_MANT_FLOTA_ODO_COL_CHECKED', False):
        cur.execute("SHOW COLUMNS FROM vehiculos LIKE 'odometro_virtual_km'")
        current_app.config['BQA_MANT_FLOTA_HAS_ODO_VIRTUAL'] = bool(cur.fetchone())
        current_app.config['BQA_MANT_FLOTA_ODO_COL_CHECKED'] = True
    return bool(current_app.config.get('BQA_MANT_FLOTA_HAS_ODO_VIRTUAL', False))


def _obtener_telemetria_actual_por_placa(cur, empresa_id):
    """
    Obtiene por vehículo el último viaje y kilometraje desde bitacora_viajes_flotacarga,
    complementado con odometro_virtual_km e inspeccion_preoperacional (Ley 1).
    """
    mapa_telemetria = {}

    cur.execute("""
        SELECT placa,
               MAX(COALESCE(kilometraje_evento, 0)) AS max_km_bitacora,
               MAX(fecha_hora_inicio) AS ultima_fecha_bitacora
        FROM bitacora_viajes_flotacarga
        WHERE id_empresa = %s
        GROUP BY placa
    """, (empresa_id,))
    for r in cur.fetchall():
        pl = str(r['placa']).upper().strip()
        f_bit = r['ultima_fecha_bitacora']
        if isinstance(f_bit, datetime):
            f_bit_date = f_bit.date()
        elif isinstance(f_bit, date):
            f_bit_date = f_bit
        else:
            f_bit_date = None
        mapa_telemetria[pl] = {
            'km_bitacora': float(r['max_km_bitacora'] or 0.0),
            'km_actual': float(r['max_km_bitacora'] or 0.0),
            'ultima_fecha_viaje': f_bit_date
        }

    if _tiene_columna_odo_virtual(cur):
        cur.execute(
            "SELECT placa, COALESCE(odometro_virtual_km, 0) AS odo_virtual FROM vehiculos WHERE id_empresa = %s",
            (empresa_id,)
        )
        for rv in cur.fetchall():
            pl = str(rv['placa']).upper().strip()
            odo_v = float(rv['odo_virtual'] or 0.0)
            if pl not in mapa_telemetria:
                mapa_telemetria[pl] = {'km_bitacora': 0.0, 'km_actual': odo_v, 'ultima_fecha_viaje': None}
            elif odo_v > mapa_telemetria[pl]['km_actual']:
                mapa_telemetria[pl]['km_actual'] = odo_v

    cur.execute("""
        SELECT placa_vehiculo AS placa,
               MAX(COALESCE(kilometraje_inicial, 0)) AS max_km_preop,
               MAX(fecha_inspeccion) AS ultima_fecha_preop
        FROM inspeccion_preoperacional
        WHERE id_empresa = %s
        GROUP BY placa_vehiculo
    """, (empresa_id,))
    for rp in cur.fetchall():
        pl = str(rp['placa']).upper().strip()
        km_p = float(rp['max_km_preop'] or 0.0)
        f_p = rp['ultima_fecha_preop']
        if pl not in mapa_telemetria:
            mapa_telemetria[pl] = {'km_bitacora': 0.0, 'km_actual': km_p, 'ultima_fecha_viaje': f_p}
        else:
            if km_p > mapa_telemetria[pl]['km_actual']:
                mapa_telemetria[pl]['km_actual'] = km_p
            if mapa_telemetria[pl]['ultima_fecha_viaje'] is None and f_p is not None:
                mapa_telemetria[pl]['ultima_fecha_viaje'] = f_p

    return mapa_telemetria


def _obtener_historial_maestra_por_placa(cur, empresa_id):
    """
    Consulta en maestra_mantenimiento_flota (para la empresa y cada placa) cuándo fue
    la última vez que se ejecutó un mantenimiento preventivo para precargar la línea base.
    """
    cur.execute("""
        SELECT id, placa, sistema, tipo_de_mantenimiento, detalle_repuesto_insumo,
               kilometraje_al_solicitar, estado,
               COALESCE(fecha_fin_programada, fecha_programada, DATE(fecha)) AS fecha_ref
        FROM maestra_mantenimiento_flota
        WHERE empresa_id = %s
        ORDER BY
            CASE WHEN LOWER(estado) = 'ejecutado' THEN 0 ELSE 1 END ASC,
            COALESCE(fecha_fin_programada, fecha_programada, DATE(fecha)) DESC,
            id DESC
    """, (empresa_id,))

    historial = {}
    for row in cur.fetchall():
        pl = str(row['placa']).upper().strip()
        est = str(row.get('estado') or '').strip().lower()
        tipo_m = str(row.get('tipo_de_mantenimiento') or '').strip().lower()
        f_ref = row.get('fecha_ref')
        fecha_iso = f_ref.strftime('%Y-%m-%d') if hasattr(f_ref, 'strftime') else (str(f_ref) if f_ref else '')
        km_reg = round(float(row.get('kilometraje_al_solicitar') or 0.0), 1)

        if pl not in historial:
            historial[pl] = {
                'ultimo_preventivo_ejecutado': None,
                'ultimo_ejecutado_cualquiera': None
            }

        item_info = {
            'id': row['id'],
            'fecha': fecha_iso,
            'km': km_reg,
            'sistema': row.get('sistema') or 'Mantenimiento',
            'detalle': row.get('detalle_repuesto_insumo') or '',
            'tipo_mantenimiento': row.get('tipo_de_mantenimiento') or '',
            'estado': est
        }

        if est == 'ejecutado':
            if historial[pl]['ultimo_ejecutado_cualquiera'] is None:
                historial[pl]['ultimo_ejecutado_cualquiera'] = item_info
            if tipo_m == 'preventivo' and historial[pl]['ultimo_preventivo_ejecutado'] is None:
                historial[pl]['ultimo_preventivo_ejecutado'] = item_info

    return historial


def _obtener_resumen_operativo_hoy(cur, empresa_id):
    hoy = datetime.now().date()
    cur.execute("""
        SELECT COUNT(*) AS total
        FROM vehiculos
        WHERE id_empresa = %s AND LOWER(COALESCE(propiedad, 'propio')) != 'tercero'
    """, (empresa_id,))
    row_tot = cur.fetchone()
    total_flota = int(row_tot['total'] or 0) if row_tot else 0

    cur.execute("""
        SELECT placa, estado, fecha_programada, COALESCE(fecha_fin_programada, fecha_programada) AS fecha_fin
        FROM maestra_mantenimiento_flota
        WHERE empresa_id = %s AND estado IN ('solicitado', 'programado', 'en_mantenimiento')
    """, (empresa_id,))
    ordenes_abiertas = cur.fetchall()

    placas_en_taller = set()
    placas_programadas_hoy = set()
    sin_fecha = 0

    for o in ordenes_abiertas:
        est = str(o.get('estado') or '').strip().lower()
        f_ini = o.get('fecha_programada')
        f_fin = o.get('fecha_fin') or f_ini
        if not f_ini and est == 'solicitado':
            sin_fecha += 1
        if est == 'en_mantenimiento':
            placas_en_taller.add(o['placa'])
        elif f_ini and f_ini <= hoy <= f_fin:
            placas_programadas_hoy.add(o['placa'])

    indisponibles_hoy = placas_en_taller.union(placas_programadas_hoy)
    disponibles_hoy = max(0, total_flota - len(indisponibles_hoy))

    return {
        'total_flota': total_flota,
        'en_mantenimiento_hoy': len(placas_en_taller),
        'programados_hoy': len(placas_programadas_hoy),
        'disponibles_hoy': disponibles_hoy,
        'ordenes_sin_fecha': sin_fecha
    }


# ==============================================================================
# MOTOR CENTRALIZADO DEL TABLERO EN VIVO (RUTA + PREOPERACIONAL + PREVENTIVO)
# ==============================================================================
def obtener_datos_tablero(empresa_id):
    mysql.connection.commit()
    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        cur.execute("""
            SELECT placa, referencia, tipo, caja_de_carga, propiedad
            FROM vehiculos
            WHERE id_empresa = %s
            ORDER BY placa ASC
        """, (empresa_id,))
        vehiculos_db = cur.fetchall()

        tablero_general = {}
        for v in vehiculos_db:
            placa = str(v['placa']).upper().strip()
            tablero_general[placa] = {
                'info_vehiculo': {
                    'placa': placa,
                    'referencia': v.get('referencia') or '',
                    'tipo': v.get('tipo') or 'Sin clasificar'
                },
                'alertas': []
            }

        cur.execute("""
            SELECT id, placa, origen_solicitud, sistema, estado, fecha_programada, DATE(fecha) AS fecha_orden
            FROM maestra_mantenimiento_flota
            WHERE empresa_id = %s
              AND (estado IN ('solicitado', 'programado', 'en_mantenimiento') OR fecha >= DATE_SUB(NOW(), INTERVAL 7 DAY))
        """, (empresa_id,))
        ordenes_existentes = cur.fetchall()

        ordenes_abiertas_map = {
            int(o['id']): o for o in ordenes_existentes
            if str(o.get('estado') or '').lower() in ('solicitado', 'programado', 'en_mantenimiento')
        }
        llaves_correctivas_gestionadas = {
            (str(o['placa']).upper().strip(), str(o['origen_solicitud']).upper().strip(), str(o['sistema']).strip())
            for o in ordenes_existentes
            if str(o.get('estado') or '').lower() in ('solicitado', 'programado', 'en_mantenimiento')
        }

        # 1. Novedades de Ruta (Bitácora de Telemetría últimas 48h)
        cur.execute("""
            SELECT placa, tipo_evento, subtipo_evento, descripcion, fecha_hora_inicio, kilometraje_evento
            FROM bitacora_viajes_flotacarga 
            WHERE id_empresa = %s AND tipo_evento = 'NOVEDAD'
              AND subtipo_evento IN ('Varada', 'Incidente Vial')
              AND fecha_hora_inicio >= DATE_SUB(NOW(), INTERVAL 48 HOUR)
            ORDER BY fecha_hora_inicio DESC
        """, (empresa_id,))
        for n_ruta in cur.fetchall():
            placa = str(n_ruta['placa']).upper().strip()
            if placa in tablero_general:
                fecha_str = (
                    n_ruta['fecha_hora_inicio'].strftime('%Y-%m-%d %H:%M')
                    if hasattr(n_ruta['fecha_hora_inicio'], 'strftime')
                    else str(n_ruta['fecha_hora_inicio'])
                )
                desc_original = str(n_ruta.get('descripcion') or '')
                sistema_afectado = "Otros"
                descripcion_limpia = desc_original

                if "[SISTEMA AFECTADO:" in desc_original:
                    try:
                        partes = desc_original.split('] ')
                        sistema_afectado = partes[0].replace("[SISTEMA AFECTADO: ", "").strip()
                        descripcion_limpia = '] '.join(partes[1:]) if len(partes) > 1 else desc_original
                    except Exception:
                        pass

                if (placa, 'RUTA', sistema_afectado) in llaves_correctivas_gestionadas:
                    continue

                km_solicitud = float(n_ruta.get('kilometraje_evento') or 0.0)
                tablero_general[placa]['alertas'].append({
                    'origen': 'RUTA',
                    'fecha': fecha_str,
                    'estado': 'TELEMETRÍA',
                    'titulo': n_ruta['subtipo_evento'],
                    'descripcion': descripcion_limpia,
                    'sistema': sistema_afectado,
                    'kilometraje': round(km_solicitud, 1),
                    'id_empalme': None,
                    'tipo_mant_sugerido': 'Correctivo'
                })

        # 2. Hallazgos Preoperacionales (últimos 7 días)
        cur.execute("""
            SELECT placa_vehiculo AS placa, fecha_inspeccion, hora_inspeccion,
                   kilometraje_inicial, detalles_novedades_json
            FROM inspeccion_preoperacional 
            WHERE id_empresa = %s 
              AND fecha_inspeccion >= DATE_SUB(CURDATE(), INTERVAL 7 DAY)
              AND detalles_novedades_json != '{}' AND detalles_novedades_json IS NOT NULL
            ORDER BY fecha_inspeccion DESC, hora_inspeccion DESC
        """, (empresa_id,))

        mapa_sistemas = {
            'mec_': 'Condiciones Mecánicas Básicas',
            'luc_': 'Sistema de Luces',
            'lla_': 'Suspensión y Llantas',
            'fre_': 'Sistema de Frenos y Mandos',
            'car_': 'Carrocería y Estructura',
            'equ_': 'Equipo de Prevención'
        }

        for p_doc in cur.fetchall():
            placa = str(p_doc['placa']).upper().strip()
            if placa in tablero_general:
                try:
                    hallazgos = json.loads(p_doc['detalles_novedades_json'])
                    km_solicitud = float(p_doc.get('kilometraje_inicial') or 0.0)

                    for componente, info in hallazgos.items():
                        if int(info.get('estado', 1)) in (2, 3):
                            nombre_amigable = (
                                componente.replace('mec_', '')
                                .replace('luc_', '')
                                .replace('lla_', '')
                                .replace('fre_', '')
                                .replace('car_', '')
                                .replace('equ_', '')
                                .replace('_', ' ')
                                .title()
                            )
                            fecha_str = f"{p_doc['fecha_inspeccion']} {p_doc['hora_inspeccion']}"
                            prefijo = componente[:4]
                            sistema_afectado = mapa_sistemas.get(prefijo, 'Otros')

                            if (placa, 'PREOPERACIONAL', sistema_afectado) in llaves_correctivas_gestionadas:
                                continue

                            tablero_general[placa]['alertas'].append({
                                'origen': 'PREOPERACIONAL',
                                'fecha': fecha_str,
                                'estado': 'CRÍTICA' if int(info.get('estado')) == 3 else 'AJUSTE',
                                'titulo': nombre_amigable,
                                'descripcion': info.get('detalle', 'Sin detalle adicional'),
                                'sistema': sistema_afectado,
                                'kilometraje': round(km_solicitud, 1),
                                'id_empalme': None,
                                'tipo_mant_sugerido': 'Correctivo'
                            })
                except Exception:
                    pass

        # 3. Vigilancia Silenciosa de Rutinas Preventivas (<= 8 días o <= 800 km, lo que ocurra primero)
        telemetria_map = _obtener_telemetria_actual_por_placa(cur, empresa_id)
        hoy = datetime.now().date()

        cur.execute("""
            SELECT id, placa, tipo, sistema, nombre_rutina, descripcion_rutina,
                   fecha_ejecucion, km_ejecucion, estado_empalme, id_orden_activa
            FROM rutinas_empalme_preventivo_flota
            WHERE empresa_id = %s AND estado_empalme IN ('activo', 'en_orden')
            ORDER BY fecha_ejecucion ASC, km_ejecucion ASC
        """, (empresa_id,))

        for emp in cur.fetchall():
            placa = str(emp['placa']).upper().strip()
            if placa not in tablero_general:
                continue

            datos_tel = telemetria_map.get(placa, {'km_bitacora': 0.0, 'km_actual': 0.0, 'ultima_fecha_viaje': None})
            km_actual = float(datos_tel['km_actual'] or 0.0)
            f_ult_viaje = datos_tel['ultima_fecha_viaje']
            fecha_ref = max(hoy, f_ult_viaje) if f_ult_viaje else hoy

            f_meta = emp.get('fecha_ejecucion')
            km_meta = float(emp['km_ejecucion']) if emp.get('km_ejecucion') is not None else None

            dias_restantes = (f_meta - fecha_ref).days if f_meta else None
            km_restantes = round(km_meta - km_actual, 1) if (km_meta is not None and km_meta > 0) else None

            id_ord_act = int(emp['id_orden_activa']) if emp.get('id_orden_activa') else None
            nota_adelanto = ""
            if id_ord_act and id_ord_act in ordenes_abiertas_map:
                ord_abierta = ordenes_abiertas_map[id_ord_act]
                est_ord = str(ord_abierta.get('estado') or '').lower()
                f_prog_ord = ord_abierta.get('fecha_programada')
                if est_ord == 'en_mantenimiento':
                    continue
                if f_prog_ord and (km_restantes is None or km_restantes > 800 or (f_prog_ord - hoy).days <= 8):
                    continue
                if f_prog_ord and km_restantes is not None and km_restantes <= 800:
                    nota_adelanto = f"[Ya agendado para {f_prog_ord} — Adelantar cita por Km] "

            dispara_fecha = (dias_restantes is not None and dias_restantes <= 8)
            dispara_km = (km_restantes is not None and km_restantes <= 800)
            vencido = (
                (dias_restantes is not None and dias_restantes < 0) or
                (km_restantes is not None and km_restantes < 0)
            )

            if dispara_fecha or dispara_km:
                partes_alerta = []
                if dispara_fecha:
                    if dias_restantes < 0:
                        partes_alerta.append(f"Fecha vencida por {abs(dias_restantes)} día(s) [Meta: {f_meta}]")
                    elif dias_restantes == 0:
                        partes_alerta.append(f"Vence HOY [{f_meta}]")
                    else:
                        partes_alerta.append(f"Faltan {dias_restantes} día(s) [Meta: {f_meta}]")

                if dispara_km:
                    if km_restantes < 0:
                        partes_alerta.append(f"Excedido por {abs(km_restantes):,.0f} km [Meta: {km_meta:,.0f} km | Actual: {km_actual:,.0f} km]")
                    else:
                        partes_alerta.append(f"Faltan {km_restantes:,.0f} km [Meta: {km_meta:,.0f} km | Actual: {km_actual:,.0f} km]")

                resumen_disparo = " • ".join(partes_alerta)
                desc_base = str(emp.get('descripcion_rutina') or '').strip()
                desc_final = f"{nota_adelanto}{resumen_disparo}. {desc_base}" if desc_base else f"{nota_adelanto}{resumen_disparo}"
                fecha_mostrar = str(f_meta) if f_meta else fecha_ref.strftime('%Y-%m-%d')

                tablero_general[placa]['alertas'].append({
                    'origen': 'PREVENTIVO',
                    'fecha': fecha_mostrar,
                    'estado': 'CRÍTICA' if vencido else 'PREVENTIVO',
                    'titulo': emp['nombre_rutina'],
                    'descripcion': desc_final,
                    'sistema': emp.get('sistema') or 'Mantenimiento Preventivo',
                    'kilometraje': round(km_actual, 1),
                    'id_empalme': int(emp['id']),
                    'tipo_mant_sugerido': 'Preventivo'
                })

        return {pl: data for pl, data in tablero_general.items() if len(data['alertas']) > 0}
    finally:
        cur.close()


# ==============================================================================
# 1. RUTAS DEL TABLERO DE PROGRAMACIÓN (VISTA BASE POR DEFECTO) Y ÓRDENES
# ==============================================================================
@bp_modulo_mantenimiento_flota.route('/')
@login_required_custom
@mantenimiento_flota_required
def index():
    return redirect(url_for('mantenimiento_flota.dashboard'))


@bp_modulo_mantenimiento_flota.route('/dashboard')
@login_required_custom
@mantenimiento_flota_required
def dashboard():
    empresa_id = _obtener_empresa_id_sesion()
    tablero_inicial = obtener_datos_tablero(empresa_id)

    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        resumen_operativo = _obtener_resumen_operativo_hoy(cur, empresa_id)
    finally:
        cur.close()

    resumen_operativo['alertas_pendientes'] = sum(len(v['alertas']) for v in tablero_inicial.values())
    nombre_usr = session.get('nombre', 'Controlador')

    return render_template(
        'C_modulo_mantenimiento_flota.html',
        active_view='tablero',
        nit=session.get('nit') or empresa_id,
        empresa=session.get('empresa'),
        usuario=nombre_usr,
        nombre=nombre_usr,
        perfil=session.get('nombre_perfil', session.get('perfil', 'Controlador')),
        url_volver_hub=_resolver_url_volver_hub(),
        hoy_str=datetime.now().strftime('%Y-%m-%d'),
        tablero=tablero_inicial,
        resumen_operativo=resumen_operativo
    )


@bp_modulo_mantenimiento_flota.route('/api/tablero_vivo', methods=['GET'])
@login_required_custom
@mantenimiento_flota_required
def api_tablero_vivo():
    empresa_id = _obtener_empresa_id_sesion()
    try:
        tablero_vivo = obtener_datos_tablero(empresa_id)
        cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
        try:
            resumen_operativo = _obtener_resumen_operativo_hoy(cur, empresa_id)
        finally:
            cur.close()
        resumen_operativo['alertas_pendientes'] = sum(len(v['alertas']) for v in tablero_vivo.values())
        return jsonify({
            "status": "success",
            "tablero": tablero_vivo,
            "resumen_operativo": resumen_operativo
        }), 200
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


@bp_modulo_mantenimiento_flota.route('/crear_orden', methods=['POST'])
@login_required_custom
@mantenimiento_flota_required
def crear_orden_mantenimiento():
    placa = request.form.get('placa', '').strip().upper()
    tipo_vehiculo = request.form.get('tipo_vehiculo', '').strip()
    fecha_raw = request.form.get('fecha_alerta', '').strip()
    origen_solicitud = request.form.get('origen_solicitud', '').strip().upper()
    sistema = request.form.get('sistema', '').strip()
    titulo_novedad = request.form.get('titulo_novedad', '').strip()
    tipo_mantenimiento = request.form.get('tipo_mantenimiento', 'Correctivo').strip()
    estado_inicial = request.form.get('estado_inicial', '').strip().lower()
    redirect_destino = request.form.get('redirect_to', 'dashboard').strip()

    fecha_programada_raw = request.form.get('fecha_programada', '').strip()
    fecha_fin_prog_raw = request.form.get('fecha_fin_programada', '').strip()
    id_empalme_raw = request.form.get('id_empalme_preventivo', '').strip()

    proveedor_ejecuta = request.form.get('proveedor_ejecuta', '').strip()
    id_proveedor = request.form.get('id_proveedor', '').strip()
    orden_servicio_nro = request.form.get('orden_servicio_nro', '').strip()
    detalle_insumo = request.form.get('detalle_insumo', '').strip()

    if not detalle_insumo and titulo_novedad:
        detalle_insumo = titulo_novedad

    try:
        kilometraje = float(request.form.get('kilometraje', 0) or 0)
    except ValueError:
        kilometraje = 0.0

    try:
        cantidad = float(request.form.get('cantidad', 1) or 1)
    except ValueError:
        cantidad = 1.0

    try:
        valor_insumo_unit = float(request.form.get('valor_insumo', 0) or 0)
    except ValueError:
        valor_insumo_unit = 0.0

    try:
        valor_mano_obra = float(request.form.get('valor_mano_obra', 0) or 0)
    except ValueError:
        valor_mano_obra = 0.0

    id_empalme_preventivo = int(id_empalme_raw) if id_empalme_raw.isdigit() else None
    fecha_programada = fecha_programada_raw if fecha_programada_raw else None
    fecha_fin_programada = fecha_fin_prog_raw if fecha_fin_prog_raw else fecha_programada

    if fecha_programada and fecha_fin_programada and fecha_fin_programada < fecha_programada:
        fecha_fin_programada = fecha_programada

    if estado_inicial not in ('solicitado', 'programado', 'en_mantenimiento'):
        estado_inicial = 'programado' if fecha_programada else 'solicitado'
    elif estado_inicial == 'solicitado' and fecha_programada:
        estado_inicial = 'programado'

    fecha_registro_orden = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    if fecha_raw and len(fecha_raw) >= 10:
        try:
            if len(fecha_raw) == 10:
                datetime.strptime(fecha_raw, '%Y-%m-%d')
                fecha_registro_orden = f"{fecha_raw} {datetime.now().strftime('%H:%M:%S')}"
            else:
                fecha_registro_orden = fecha_raw
        except Exception:
            fecha_registro_orden = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

    valor_subtotal_insumo = round(valor_insumo_unit * cantidad, 2)
    valor_total = round(valor_subtotal_insumo + valor_mano_obra, 2)

    if not placa or not origen_solicitud or not sistema:
        flash('Faltan datos obligatorios (Placa, Origen o Sistema) para generar la orden.', 'danger')
        return redirect(url_for('mantenimiento_flota.dashboard'))

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            ctx_aud = _obtener_contexto_auditoria(cur)
            empresa_id = ctx_aud['empresa_id']

            cur.execute(
                "SELECT placa, tipo FROM vehiculos WHERE placa = %s AND id_empresa = %s LIMIT 1 FOR UPDATE",
                (placa, empresa_id)
            )
            veh_row = cur.fetchone()
            if not veh_row:
                mysql.connection.rollback()
                flash(f'El vehículo {placa} no pertenece a la flota de su empresa.', 'danger')
                return redirect(url_for('mantenimiento_flota.dashboard'))

            if not tipo_vehiculo:
                tipo_vehiculo = veh_row.get('tipo') or 'Camión'

            id_orden_existente = None
            if id_empalme_preventivo:
                cur.execute("""
                    SELECT id, id_orden_activa FROM rutinas_empalme_preventivo_flota
                    WHERE id = %s AND empresa_id = %s AND placa = %s
                    FOR UPDATE
                """, (id_empalme_preventivo, empresa_id, placa))
                row_emp_lock = cur.fetchone()
                if not row_emp_lock:
                    id_empalme_preventivo = None
                elif row_emp_lock.get('id_orden_activa'):
                    cur.execute("""
                        SELECT id FROM maestra_mantenimiento_flota
                        WHERE id = %s AND empresa_id = %s AND estado IN ('solicitado', 'programado', 'en_mantenimiento')
                        FOR UPDATE
                    """, (row_emp_lock['id_orden_activa'], empresa_id))
                    row_ord_prev = cur.fetchone()
                    if row_ord_prev:
                        id_orden_existente = int(row_ord_prev['id'])

            if id_orden_existente:
                cur.execute("""
                    UPDATE maestra_mantenimiento_flota
                    SET fecha_programada = %s,
                        fecha_fin_programada = %s,
                        kilometraje_al_solicitar = %s,
                        orden_de_servicio_nro = %s,
                        proveedor = %s,
                        proveedor_que_ejecuta = %s,
                        id_proveedor_que_ejecuta = %s,
                        detalle_repuesto_insumo = %s,
                        valor_repuesto_insumo_unit = %s,
                        cantidad = %s,
                        valor_repuesto_insumo = %s,
                        valor_mano_de_obra = %s,
                        valor_total = %s,
                        estado = %s
                    WHERE id = %s AND empresa_id = %s
                """, (
                    fecha_programada, fecha_fin_programada, kilometraje,
                    orden_servicio_nro or None, proveedor_ejecuta or None,
                    proveedor_ejecuta or None, id_proveedor or None,
                    detalle_insumo, valor_insumo_unit, cantidad,
                    valor_subtotal_insumo, valor_mano_obra, valor_total,
                    estado_inicial, id_orden_existente, empresa_id
                ))
                nuevo_id_orden = id_orden_existente
            else:
                cur.execute("""
                    INSERT INTO maestra_mantenimiento_flota (
                        empresa, empresa_id, placa, tipo, fecha, fecha_programada, fecha_fin_programada,
                        usuario_que_solicita, kilometraje_al_solicitar, orden_de_servicio_nro, proveedor,
                        origen_solicitud, sistema, tipo_de_mantenimiento, valor_repuesto_insumo_unit,
                        detalle_repuesto_insumo, cantidad, valor_repuesto_insumo, valor_mano_de_obra,
                        valor_total, proveedor_que_ejecuta, id_proveedor_que_ejecuta, estado, id_empalme_preventivo
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s,
                        %s, %s, %s, %s,
                        %s, %s, %s, %s,
                        %s, %s, %s, %s, %s
                    )
                """, (
                    ctx_aud['empresa'], empresa_id, placa, tipo_vehiculo, fecha_registro_orden,
                    fecha_programada, fecha_fin_programada,
                    ctx_aud['usuario'], kilometraje, orden_servicio_nro or None, proveedor_ejecuta or None,
                    origen_solicitud, sistema, tipo_mantenimiento, valor_insumo_unit,
                    detalle_insumo, cantidad, valor_subtotal_insumo, valor_mano_obra,
                    valor_total, proveedor_ejecuta or None, id_proveedor or None,
                    estado_inicial, id_empalme_preventivo
                ))
                nuevo_id_orden = cur.lastrowid

            if id_empalme_preventivo:
                cur.execute("""
                    UPDATE rutinas_empalme_preventivo_flota
                    SET estado_empalme = 'en_orden', id_orden_activa = %s
                    WHERE id = %s AND empresa_id = %s
                """, (nuevo_id_orden, id_empalme_preventivo, empresa_id))

            _registrar_auditoria_bqa(cur, ctx_aud, 'CREAR_O_PROGRAMAR_ORDEN_MANTENIMIENTO', {
                'id_orden_maestra': nuevo_id_orden,
                'placa': placa,
                'origen': origen_solicitud,
                'sistema_afectado': sistema,
                'titulo_alerta': titulo_novedad,
                'fecha_programada': fecha_programada,
                'fecha_fin_programada': fecha_fin_programada,
                'estado_inicial': estado_inicial,
                'id_empalme_preventivo': id_empalme_preventivo,
                'valor_total_calculado': valor_total
            })

            mysql.connection.commit()
            flash(f'Orden #{nuevo_id_orden} programada para {placa} ({estado_inicial.upper()}).', 'success')
            break

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            flash(f'Ocurrió una interrupción al generar la orden de servicio: {str(e)}', 'danger')
            break
        finally:
            if cur:
                cur.close()

    if redirect_destino == 'calendario':
        return redirect(url_for('mantenimiento_flota.calendario_programacion'))
    if redirect_destino == 'asignadas':
        return redirect(url_for('mantenimiento_flota.linea_base', tab='asignadas'))
    return redirect(url_for('mantenimiento_flota.dashboard'))


# ==============================================================================
# 2. LÍNEA BASE / EMPALME PREVENTIVO Y CONSULTA DE RUTINAS ASIGNADAS
# ==============================================================================
@bp_modulo_mantenimiento_flota.route('/linea_base', methods=['GET'])
@login_required_custom
@mantenimiento_flota_required
def linea_base():
    empresa_id = _obtener_empresa_id_sesion()
    catalogo_sugerido = _obtener_catalogo_sugerido()
    tipologia_param = request.args.get('tipologia', '').strip().upper()
    active_tab = request.args.get('tab', 'configurar').strip().lower()
    incluir_configurados = request.args.get('incluir_configurados', '0') == '1'

    if active_tab not in ('configurar', 'asignadas'):
        active_tab = 'configurar'

    mysql.connection.commit()
    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        resumen_operativo = _obtener_resumen_operativo_hoy(cur, empresa_id)
        telemetria_map = _obtener_telemetria_actual_por_placa(cur, empresa_id)
        historial_maestra_map = _obtener_historial_maestra_por_placa(cur, empresa_id)

        cur.execute("""
            SELECT placa, tipo, referencia, caja_de_carga, propiedad
            FROM vehiculos
            WHERE id_empresa = %s AND LOWER(COALESCE(propiedad, 'propio')) != 'tercero'
            ORDER BY placa ASC
        """, (empresa_id,))
        vehiculos_raw = cur.fetchall()

        cur.execute("""
            SELECT id, tipologia_referencia, sistema, nombre_rutina,
                   rango_km_referencia, rango_tiempo_referencia,
                   frecuencia_km, frecuencia_dias, descripcion_rutina,
                   es_personalizada, placas_aplicables
            FROM catalogo_rutinas_preventivas_flota
            WHERE empresa_id = %s AND activo = 1
            ORDER BY es_personalizada DESC, id ASC
        """, (empresa_id,))
        catalogo_empresa_rows = cur.fetchall()

        catalogo_override_map = {}
        rutinas_personalizadas_empresa = []
        for rc in catalogo_empresa_rows:
            rc_dict = dict(rc)
            catalogo_override_map[(rc_dict['tipologia_referencia'], rc_dict['nombre_rutina'])] = rc_dict
            if int(rc_dict.get('es_personalizada') or 0) == 1:
                rutinas_personalizadas_empresa.append(rc_dict)

        hoy = datetime.now().date()
        cur.execute("""
            SELECT e.id, e.id_rutina_catalogo, e.placa, e.tipo, e.sistema,
                   e.nombre_rutina, e.descripcion_rutina, e.frecuencia_km, e.frecuencia_dias,
                   e.modo_empalme, e.ultima_fecha_realizada, e.ultimo_km_realizado,
                   e.fecha_ejecucion, e.km_ejecucion, e.estado_empalme, e.id_orden_activa,
                   m.estado AS estado_orden_maestra, m.fecha_programada AS fecha_orden_maestra
            FROM rutinas_empalme_preventivo_flota e
            LEFT JOIN maestra_mantenimiento_flota m
              ON m.id = e.id_orden_activa AND m.empresa_id = e.empresa_id
            WHERE e.empresa_id = %s
            ORDER BY e.placa ASC, e.fecha_ejecucion ASC, e.km_ejecucion ASC
        """, (empresa_id,))
        empalmes_raw = cur.fetchall()

        rutinas_por_placa_set = {}
        vehiculos_asignados_map = {}

        for emp in empalmes_raw:
            e_dict = dict(emp)
            pl = str(e_dict['placa']).upper().strip()
            rutinas_por_placa_set.setdefault(pl, set()).add(e_dict['nombre_rutina'])

            tel = telemetria_map.get(pl, {'km_actual': 0.0, 'ultima_fecha_viaje': None})
            hist_m = historial_maestra_map.get(pl, {})
            ult_mant_real = hist_m.get('ultimo_preventivo_ejecutado') or hist_m.get('ultimo_ejecutado_cualquiera')

            km_act = float(tel['km_actual'] or 0.0)
            f_ult_viaje = tel['ultima_fecha_viaje']
            f_ref = max(hoy, f_ult_viaje) if f_ult_viaje else hoy

            e_dict['km_actual'] = round(km_act, 1)
            e_dict['ultima_fecha_viaje'] = str(f_ult_viaje) if f_ult_viaje else 'Sin viajes'
            e_dict['dias_restantes'] = (e_dict['fecha_ejecucion'] - f_ref).days if e_dict.get('fecha_ejecucion') else None
            e_dict['km_restantes'] = (
                round(float(e_dict['km_ejecucion']) - km_act, 1)
                if e_dict.get('km_ejecucion') is not None else None
            )

            est_ord = str(e_dict.get('estado_orden_maestra') or '').lower()
            if est_ord == 'en_mantenimiento':
                e_dict['semaforo'] = 'EN_TALLER'
                e_dict['semaforo_texto'] = f"En Taller (Orden #{e_dict['id_orden_activa']})"
            elif est_ord in ('programado', 'solicitado'):
                f_cita = e_dict.get('fecha_orden_maestra') or e_dict.get('fecha_ejecucion') or ''
                e_dict['semaforo'] = 'PROGRAMADO'
                e_dict['semaforo_texto'] = f"Programado {f_cita} (#{e_dict['id_orden_activa']})"
            else:
                venc = (
                    (e_dict['dias_restantes'] is not None and e_dict['dias_restantes'] < 0) or
                    (e_dict['km_restantes'] is not None and e_dict['km_restantes'] < 0)
                )
                prox = (
                    (e_dict['dias_restantes'] is not None and e_dict['dias_restantes'] <= 8) or
                    (e_dict['km_restantes'] is not None and e_dict['km_restantes'] <= 800)
                )
                if venc:
                    e_dict['semaforo'] = 'VENCIDO'
                    e_dict['semaforo_texto'] = 'Vencido — En Tablero'
                elif prox:
                    e_dict['semaforo'] = 'PROXIMO'
                    e_dict['semaforo_texto'] = 'Próximo (En Tablero)'
                else:
                    e_dict['semaforo'] = 'EN_CONTEO'
                    e_dict['semaforo_texto'] = 'En Conteo Activo'

            if pl not in vehiculos_asignados_map:
                vehiculos_asignados_map[pl] = {
                    'placa': pl,
                    'tipo': e_dict['tipo'],
                    'km_actual': round(km_act, 1),
                    'ultima_fecha_viaje': str(f_ult_viaje) if f_ult_viaje else 'Sin viajes',
                    'ult_mant_maestra': ult_mant_real,
                    'rutinas': []
                }
            vehiculos_asignados_map[pl]['rutinas'].append(e_dict)

        vehiculos_con_rutinas = list(vehiculos_asignados_map.values())

        tipologias_en_flota = {}
        tipologias_pendientes_flota = {}
        todos_vehiculos_enriquecidos = []

        for v in vehiculos_raw:
            pl = str(v['placa']).upper().strip()
            tipo_bd = str(v.get('tipo') or 'General').strip()
            caja_bd = str(v.get('caja_de_carga') or '').strip()
            tip_key = _mapear_vehiculo_a_tipologia(tipo_bd, caja_bd)
            tel = telemetria_map.get(pl, {'km_actual': 0.0, 'ultima_fecha_viaje': None})
            hist_m = historial_maestra_map.get(pl, {})
            ult_mant = hist_m.get('ultimo_preventivo_ejecutado') or hist_m.get('ultimo_ejecutado_cualquiera')
            tiene_rutinas = pl in rutinas_por_placa_set and len(rutinas_por_placa_set[pl]) > 0

            tipologias_en_flota.setdefault(tip_key, []).append(pl)
            if not tiene_rutinas:
                tipologias_pendientes_flota.setdefault(tip_key, []).append(pl)

            todos_vehiculos_enriquecidos.append({
                'placa': pl,
                'tipo': tipo_bd,
                'referencia': v.get('referencia') or '',
                'caja_de_carga': caja_bd,
                'tipologia_key': tip_key,
                'km_actual': round(float(tel['km_actual'] or 0.0), 1),
                'ultima_fecha_viaje': str(tel['ultima_fecha_viaje']) if tel['ultima_fecha_viaje'] else 'Sin viajes',
                'ult_mant_maestra': ult_mant,
                'tiene_rutinas_asignadas': tiene_rutinas,
                'cantidad_rutinas_asignadas': len(rutinas_por_placa_set.get(pl, set()))
            })

        if tipologia_param in catalogo_sugerido:
            tipologia_inicial = tipologia_param
        elif tipologias_pendientes_flota:
            tipologia_inicial = next(iter(tipologias_pendientes_flota.keys()))
        elif tipologias_en_flota:
            tipologia_inicial = next(iter(tipologias_en_flota.keys()))
        else:
            tipologia_inicial = 'C2_PACHA'

        bloque_base = catalogo_sugerido.get(tipologia_inicial, catalogo_sugerido['C2_PACHA'])
        rutinas_tabla = []

        for r_sug in bloque_base['rutinas']:
            ov = catalogo_override_map.get((tipologia_inicial, r_sug['nombre']))
            rutinas_tabla.append({
                'codigo': r_sug['codigo'],
                'nombre': r_sug['nombre'],
                'sistema': ov['sistema'] if ov else r_sug['sistema'],
                'rango_km': r_sug['rango_km'],
                'rango_tiempo': r_sug['rango_tiempo'],
                'frecuencia_km': ov['frecuencia_km'] if ov else r_sug['frecuencia_km'],
                'frecuencia_dias': ov['frecuencia_dias'] if ov else r_sug['frecuencia_dias'],
                'descripcion': ov['descripcion_rutina'] if ov else r_sug['descripcion'],
                'es_personalizada': 0,
                'id_catalogo': ov['id'] if ov else None
            })

        for idx_p, rp in enumerate(rutinas_personalizadas_empresa):
            if rp['tipologia_referencia'] in (tipologia_inicial, 'PERSONALIZADA'):
                rutinas_tabla.append({
                    'codigo': f"PERS_{rp['id']}_{idx_p}",
                    'nombre': rp['nombre_rutina'],
                    'sistema': rp['sistema'],
                    'rango_km': rp.get('rango_km_referencia') or 'Personalizado',
                    'rango_tiempo': rp.get('rango_tiempo_referencia') or 'Personalizado',
                    'frecuencia_km': rp.get('frecuencia_km'),
                    'frecuencia_dias': rp.get('frecuencia_dias'),
                    'descripcion': rp.get('descripcion_rutina') or '',
                    'es_personalizada': 1,
                    'id_catalogo': rp['id']
                })

        vehiculos_pendientes_vista = []
        vehiculos_ocultos_configurados = 0

        for vh in todos_vehiculos_enriquecidos:
            coincide_tipo = (
                tipologia_inicial in ('TRANSVERSAL', 'PERSONALIZADA')
                or vh['tipologia_key'] == tipologia_inicial
            )
            if not coincide_tipo:
                continue

            if vh['tiene_rutinas_asignadas'] and not incluir_configurados:
                vehiculos_ocultos_configurados += 1
                continue

            vehiculos_pendientes_vista.append(vh)

        grupos_pendientes_map = {}
        for vhp in vehiculos_pendientes_vista:
            tp = vhp['tipo']
            if tp not in grupos_pendientes_map:
                grupos_pendientes_map[tp] = {'tipo': tp, 'cantidad': 0, 'placas': []}
            grupos_pendientes_map[tp]['cantidad'] += 1
            grupos_pendientes_map[tp]['placas'].append(vhp['placa'])
        grupos_pendientes = list(grupos_pendientes_map.values())

    finally:
        cur.close()

    nombre_usr = session.get('nombre', 'Controlador')

    return render_template(
        'C_modulo_mantenimiento_flota.html',
        active_view='linea_base',
        active_tab=active_tab,
        incluir_configurados=incluir_configurados,
        nit=session.get('nit') or empresa_id,
        empresa=session.get('empresa'),
        usuario=nombre_usr,
        nombre=nombre_usr,
        perfil=session.get('nombre_perfil', session.get('perfil', 'Controlador')),
        url_volver_hub=_resolver_url_volver_hub(),
        hoy_str=datetime.now().strftime('%Y-%m-%d'),
        resumen_operativo=resumen_operativo,
        catalogo_sugerido=catalogo_sugerido,
        tipologia_inicial=tipologia_inicial,
        tipologia_nombre_actual=bloque_base['nombre'],
        tipologias_en_flota=tipologias_en_flota,
        tipologias_pendientes_flota=tipologias_pendientes_flota,
        rutinas_tabla=rutinas_tabla,
        vehiculos_pendientes=vehiculos_pendientes_vista,
        vehiculos_ocultos_configurados=vehiculos_ocultos_configurados,
        grupos_pendientes=grupos_pendientes,
        vehiculos_con_rutinas=vehiculos_con_rutinas,
        rutinas_personalizadas_empresa=rutinas_personalizadas_empresa
    )


@bp_modulo_mantenimiento_flota.route('/linea_base/guardar_unificado', methods=['POST'])
@login_required_custom
@mantenimiento_flota_required
def guardar_linea_base_unificada():
    tipologia_key = request.form.get('tipologia_actual', 'C2_PACHA').strip().upper()
    codigos_rutinas = request.form.getlist('rutina_codigo')
    modo_alcance = request.form.get('modo_alcance', 'PLACA').strip().upper()

    if not codigos_rutinas:
        flash('Seleccione al menos una rutina preventiva en la tabla superior.', 'warning')
        return redirect(url_for('mantenimiento_flota.linea_base', tipologia=tipologia_key, tab='configurar'))

    rutinas_seleccionadas = []
    for cod in codigos_rutinas:
        nombre_r = request.form.get(f'nombre_{cod}', '').strip()
        sistema_r = request.form.get(f'sistema_{cod}', 'Mantenimiento Preventivo').strip()
        desc_r = request.form.get(f'desc_{cod}', '').strip()
        rango_km_r = request.form.get(f'rango_km_{cod}', '').strip()
        rango_t_r = request.form.get(f'rango_tiempo_{cod}', '').strip()
        es_pers_r = 1 if request.form.get(f'es_pers_{cod}', '0') == '1' else 0

        km_raw = request.form.get(f'freq_km_{cod}', '').strip()
        dias_raw = request.form.get(f'freq_dias_{cod}', '').strip()

        freq_km = int(float(km_raw)) if km_raw and float(km_raw) > 0 else None
        freq_dias = int(float(dias_raw)) if dias_raw and float(dias_raw) > 0 else None

        if not nombre_r or (freq_km is None and freq_dias is None):
            continue

        rutinas_seleccionadas.append({
            'codigo': cod,
            'nombre': nombre_r,
            'sistema': sistema_r,
            'descripcion': desc_r,
            'rango_km': rango_km_r,
            'rango_tiempo': rango_t_r,
            'frecuencia_km': freq_km,
            'frecuencia_dias': freq_dias,
            'es_personalizada': es_pers_r
        })

    if not rutinas_seleccionadas:
        flash('Verifique que las rutinas marcadas tengan al menos un intervalo válido en kilómetros o en días.', 'danger')
        return redirect(url_for('mantenimiento_flota.linea_base', tipologia=tipologia_key, tab='configurar'))

    placas_marcadas = [p.strip().upper() for p in request.form.getlist('placas_seleccionadas') if p.strip()]
    tipo_grupo = request.form.get('tipo_grupo_objetivo', '').strip()

    if modo_alcance == 'PLACA' and not placas_marcadas:
        flash('Marque al menos un vehículo pendiente para asignarle las rutinas preventivas.', 'warning')
        return redirect(url_for('mantenimiento_flota.linea_base', tipologia=tipologia_key, tab='configurar'))

    if modo_alcance == 'GRUPO_TIPO' and not tipo_grupo:
        flash('Seleccione el grupo por Tipo de Vehículo al cual aplicará la programación inicial.', 'warning')
        return redirect(url_for('mantenimiento_flota.linea_base', tipologia=tipologia_key, tab='configurar'))

    hoy = datetime.now().date()
    ahora_str = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            ctx_aud = _obtener_contexto_auditoria(cur)
            empresa_id = ctx_aud['empresa_id']
            telemetria_map = _obtener_telemetria_actual_por_placa(cur, empresa_id)

            if modo_alcance == 'PLACA':
                fmt_pl = ','.join(['%s'] * len(placas_marcadas))
                cur.execute(f"""
                    SELECT placa, tipo FROM vehiculos
                    WHERE id_empresa = %s AND placa IN ({fmt_pl})
                    FOR UPDATE
                """, tuple([empresa_id] + placas_marcadas))
                vehiculos_destino = cur.fetchall()
            else:
                cur.execute("""
                    SELECT v.placa, v.tipo
                    FROM vehiculos v
                    WHERE v.id_empresa = %s
                      AND v.tipo = %s
                      AND LOWER(COALESCE(v.propiedad, 'propio')) != 'tercero'
                      AND NOT EXISTS (
                          SELECT 1 FROM rutinas_empalme_preventivo_flota r
                          WHERE r.empresa_id = v.id_empresa AND r.placa = v.placa
                      )
                    FOR UPDATE
                """, (empresa_id, tipo_grupo))
                vehiculos_destino = cur.fetchall()

            if not vehiculos_destino:
                mysql.connection.rollback()
                flash('No se encontraron vehículos pendientes válidos para asignar.', 'warning')
                return redirect(url_for('mantenimiento_flota.linea_base', tipologia=tipologia_key, tab='configurar'))

            placas_afectadas = [str(v['placa']).upper().strip() for v in vehiculos_destino]

            config_por_placa = {}
            for vh in vehiculos_destino:
                pl = str(vh['placa']).upper().strip()
                if modo_alcance == 'GRUPO_TIPO':
                    modo_vh = request.form.get('grupo_modo_empalme', 'META_DIRECTA').strip().upper()
                    f_ult_raw = request.form.get('grupo_ult_fecha', '').strip()
                    km_ult_raw = request.form.get('grupo_ult_km', '').strip()
                    f_prox_raw = request.form.get('grupo_prox_fecha', '').strip()
                    km_prox_raw = request.form.get('grupo_prox_km', '').strip()
                else:
                    modo_vh = request.form.get(f'modo_empalme_{pl}', 'META_DIRECTA').strip().upper()
                    f_ult_raw = request.form.get(f'ult_fecha_{pl}', '').strip()
                    km_ult_raw = request.form.get(f'ult_km_{pl}', '').strip()
                    f_prox_raw = request.form.get(f'prox_fecha_{pl}', '').strip()
                    km_prox_raw = request.form.get(f'prox_km_{pl}', '').strip()

                f_ult_dt = datetime.strptime(f_ult_raw, '%Y-%m-%d').date() if f_ult_raw else None
                km_ult_val = float(km_ult_raw) if km_ult_raw != '' else None
                f_prox_dt = datetime.strptime(f_prox_raw, '%Y-%m-%d').date() if f_prox_raw else None
                km_prox_val = float(km_prox_raw) if km_prox_raw != '' else None

                if modo_vh == 'ULTIMA_VEZ' and f_ult_dt is None and km_ult_val is None:
                    mysql.connection.rollback()
                    flash(f'Ingrese el último kilometraje o la última fecha realizada para el vehículo {pl}.', 'danger')
                    return redirect(url_for('mantenimiento_flota.linea_base', tipologia=tipologia_key, tab='configurar'))

                if modo_vh == 'META_DIRECTA' and f_prox_dt is None and km_prox_val is None:
                    mysql.connection.rollback()
                    flash(f'Ingrese el próximo kilometraje o la próxima fecha programada para el vehículo {pl}.', 'danger')
                    return redirect(url_for('mantenimiento_flota.linea_base', tipologia=tipologia_key, tab='configurar'))

                config_por_placa[pl] = {
                    'tipo': str(vh.get('tipo') or 'General').strip(),
                    'modo': modo_vh,
                    'ult_fecha': f_ult_dt,
                    'ult_km': km_ult_val,
                    'prox_fecha': f_prox_dt,
                    'prox_km': km_prox_val,
                    'km_actual': float(telemetria_map.get(pl, {}).get('km_actual', 0.0) or 0.0)
                }

            total_empalmes = 0
            total_ordenes_programadas = 0

            for rut in rutinas_seleccionadas:
                cur.execute("""
                    SELECT id, placas_aplicables
                    FROM catalogo_rutinas_preventivas_flota
                    WHERE empresa_id = %s AND tipologia_referencia = %s AND nombre_rutina = %s
                    LIMIT 1 FOR UPDATE
                """, (empresa_id, tipologia_key, rut['nombre']))
                row_cat = cur.fetchone()

                if row_cat:
                    try:
                        pl_prev = json.loads(row_cat['placas_aplicables']) if row_cat.get('placas_aplicables') else []
                    except Exception:
                        pl_prev = []
                    pl_unidas = sorted(list(set(pl_prev + placas_afectadas)))
                    cur.execute("""
                        UPDATE catalogo_rutinas_preventivas_flota
                        SET sistema = %s,
                            rango_km_referencia = %s,
                            rango_tiempo_referencia = %s,
                            frecuencia_km = %s,
                            frecuencia_dias = %s,
                            descripcion_rutina = %s,
                            placas_aplicables = %s,
                            activo = 1
                        WHERE id = %s AND empresa_id = %s
                    """, (
                        rut['sistema'], rut['rango_km'], rut['rango_tiempo'],
                        rut['frecuencia_km'], rut['frecuencia_dias'],
                        rut['descripcion'], json.dumps(pl_unidas),
                        row_cat['id'], empresa_id
                    ))
                    id_catalogo = int(row_cat['id'])
                else:
                    cur.execute("""
                        INSERT INTO catalogo_rutinas_preventivas_flota (
                            empresa_id, empresa, tipologia_referencia, sistema, nombre_rutina,
                            rango_km_referencia, rango_tiempo_referencia, frecuencia_km, frecuencia_dias,
                            descripcion_rutina, es_personalizada, placas_aplicables, activo
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 1)
                    """, (
                        empresa_id, ctx_aud['empresa'], tipologia_key, rut['sistema'], rut['nombre'],
                        rut['rango_km'], rut['rango_tiempo'], rut['frecuencia_km'], rut['frecuencia_dias'],
                        rut['descripcion'], rut['es_personalizada'], json.dumps(placas_afectadas)
                    ))
                    id_catalogo = int(cur.lastrowid)

                f_km = rut['frecuencia_km']
                f_dias = rut['frecuencia_dias']

                for pl in placas_afectadas:
                    cfg = config_por_placa[pl]

                    if cfg['modo'] == 'ULTIMA_VEZ':
                        base_fecha = cfg['ult_fecha'] if cfg['ult_fecha'] else hoy
                        base_km = cfg['ult_km'] if cfg['ult_km'] is not None else cfg['km_actual']
                        fecha_ejec = (base_fecha + timedelta(days=f_dias)) if f_dias else None
                        km_ejec = round(base_km + f_km, 2) if f_km else None
                        ult_f_db = cfg['ult_fecha']
                        ult_km_db = cfg['ult_km']
                    else:
                        fecha_ejec = (
                            cfg['prox_fecha']
                            if cfg['prox_fecha']
                            else ((hoy + timedelta(days=f_dias)) if (f_dias and cfg['prox_km'] is None) else None)
                        )
                        km_ejec = (
                            round(cfg['prox_km'], 2)
                            if (cfg['prox_km'] is not None and f_km is not None)
                            else (round(cfg['prox_km'], 2) if (cfg['prox_km'] is not None and fecha_ejec is None) else None)
                        )
                        ult_f_db = None
                        ult_km_db = None

                    cur.execute("""
                        INSERT INTO rutinas_empalme_preventivo_flota (
                            empresa_id, empresa, id_rutina_catalogo, placa, tipo, sistema,
                            nombre_rutina, descripcion_rutina, frecuencia_km, frecuencia_dias,
                            modo_empalme, ultima_fecha_realizada, ultimo_km_realizado,
                            fecha_ejecucion, km_ejecucion, estado_empalme, id_orden_activa
                        ) VALUES (
                            %s, %s, %s, %s, %s, %s,
                            %s, %s, %s, %s,
                            %s, %s, %s,
                            %s, %s, 'activo', NULL
                        )
                        ON DUPLICATE KEY UPDATE
                            id = LAST_INSERT_ID(id),
                            id_rutina_catalogo = VALUES(id_rutina_catalogo),
                            tipo = VALUES(tipo),
                            sistema = VALUES(sistema),
                            descripcion_rutina = VALUES(descripcion_rutina),
                            frecuencia_km = VALUES(frecuencia_km),
                            frecuencia_dias = VALUES(frecuencia_dias),
                            modo_empalme = VALUES(modo_empalme),
                            ultima_fecha_realizada = VALUES(ultima_fecha_realizada),
                            ultimo_km_realizado = VALUES(ultimo_km_realizado),
                            fecha_ejecucion = VALUES(fecha_ejecucion),
                            km_ejecucion = VALUES(km_ejecucion),
                            estado_empalme = 'activo'
                    """, (
                        empresa_id, ctx_aud['empresa'], id_catalogo, pl, cfg['tipo'],
                        rut['sistema'], rut['nombre'], rut['descripcion'],
                        f_km, f_dias, cfg['modo'], ult_f_db, ult_km_db,
                        fecha_ejec, km_ejec
                    ))
                    id_empalme = int(cur.lastrowid)
                    total_empalmes += 1

                    if cfg['modo'] == 'META_DIRECTA' and fecha_ejec is not None:
                        cur.execute("""
                            SELECT id FROM maestra_mantenimiento_flota
                            WHERE empresa_id = %s AND id_empalme_preventivo = %s
                              AND estado IN ('solicitado', 'programado', 'en_mantenimiento')
                            LIMIT 1 FOR UPDATE
                        """, (empresa_id, id_empalme))
                        ord_previa = cur.fetchone()
                        detalle_prog = f"[PROGRAMACIÓN INICIAL PREVENTIVA] {rut['nombre']}"

                        if ord_previa:
                            id_ord = int(ord_previa['id'])
                            cur.execute("""
                                UPDATE maestra_mantenimiento_flota
                                SET fecha_programada = %s,
                                    fecha_fin_programada = %s,
                                    sistema = %s,
                                    detalle_repuesto_insumo = %s,
                                    estado = 'programado'
                                WHERE id = %s AND empresa_id = %s
                            """, (fecha_ejec, fecha_ejec, rut['sistema'], detalle_prog, id_ord, empresa_id))
                        else:
                            cur.execute("""
                                INSERT INTO maestra_mantenimiento_flota (
                                    empresa, empresa_id, placa, tipo, fecha, fecha_programada, fecha_fin_programada,
                                    usuario_que_solicita, kilometraje_al_solicitar, orden_de_servicio_nro, proveedor,
                                    origen_solicitud, sistema, tipo_de_mantenimiento, valor_repuesto_insumo_unit,
                                    detalle_repuesto_insumo, cantidad, valor_repuesto_insumo, valor_mano_de_obra,
                                    valor_total, proveedor_que_ejecuta, id_proveedor_que_ejecuta, estado, id_empalme_preventivo
                                ) VALUES (
                                    %s, %s, %s, %s, %s, %s, %s,
                                    %s, %s, NULL, NULL,
                                    'PREVENTIVO', %s, 'Preventivo', 0,
                                    %s, 1, 0, 0,
                                    0, NULL, NULL, 'programado', %s
                                )
                            """, (
                                ctx_aud['empresa'], empresa_id, pl, cfg['tipo'], ahora_str, fecha_ejec, fecha_ejec,
                                ctx_aud['usuario'], cfg['km_actual'],
                                rut['sistema'], detalle_prog, id_empalme
                            ))
                            id_ord = int(cur.lastrowid)

                        cur.execute("""
                            UPDATE rutinas_empalme_preventivo_flota
                            SET estado_empalme = 'en_orden', id_orden_activa = %s
                            WHERE id = %s AND empresa_id = %s
                        """, (id_ord, id_empalme, empresa_id))
                        total_ordenes_programadas += 1

            _registrar_auditoria_bqa(cur, ctx_aud, 'GUARDAR_LINEA_BASE_UNIFICADA', {
                'tipologia': tipologia_key,
                'modo_alcance': modo_alcance,
                'placas_configuradas': placas_afectadas,
                'rutinas_asignadas': [r['nombre'] for r in rutinas_seleccionadas],
                'total_registros_empalme': total_empalmes,
                'ordenes_programadas_calendario': total_ordenes_programadas
            })

            mysql.connection.commit()

            msg_extra = (
                f" y {total_ordenes_programadas} orden(es) agendada(s) de inmediato en el Calendario."
                if total_ordenes_programadas > 0 else "."
            )
            flash(
                f"Línea base configurada para {', '.join(placas_afectadas)}: {total_empalmes} rutina(s) activa(s){msg_extra}",
                'success'
            )
            return redirect(url_for('mantenimiento_flota.linea_base', tipologia=tipologia_key, tab='asignadas'))

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            flash(f'Error al guardar la línea base preventiva: {str(e)}', 'danger')
            break
        finally:
            if cur:
                cur.close()

    return redirect(url_for('mantenimiento_flota.linea_base', tipologia=tipologia_key, tab='configurar'))


@bp_modulo_mantenimiento_flota.route('/linea_base/agregar_personalizada', methods=['POST'])
@login_required_custom
@mantenimiento_flota_required
def agregar_rutina_personalizada():
    tipologia_ref = request.form.get('tipologia_referencia', 'PERSONALIZADA').strip().upper() or 'PERSONALIZADA'
    sistema = request.form.get('sistema', 'Mantenimiento Preventivo').strip()
    nombre_rutina = request.form.get('nombre_rutina', '').strip()
    km_raw = request.form.get('frecuencia_km', '').strip()
    dias_raw = request.form.get('frecuencia_dias', '').strip()
    descripcion = request.form.get('descripcion_rutina', '').strip()

    freq_km = int(float(km_raw)) if km_raw and float(km_raw) > 0 else None
    freq_dias = int(float(dias_raw)) if dias_raw and float(dias_raw) > 0 else None

    if not nombre_rutina or not descripcion:
        flash('El nombre y la descripción técnica de la rutina personalizada son obligatorios.', 'danger')
        return redirect(url_for('mantenimiento_flota.linea_base', tipologia=tipologia_ref, tab='configurar'))

    if freq_km is None and freq_dias is None:
        flash('Debe indicar al menos una frecuencia de ejecución (en kilómetros o en días).', 'danger')
        return redirect(url_for('mantenimiento_flota.linea_base', tipologia=tipologia_ref, tab='configurar'))

    rango_km_txt = f"Cada {freq_km:,} km" if freq_km else "No aplica por km"
    rango_tiempo_txt = f"Cada {freq_dias} días" if freq_dias else "No aplica por tiempo"

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            ctx_aud = _obtener_contexto_auditoria(cur)
            empresa_id = ctx_aud['empresa_id']

            cur.execute("""
                SELECT id FROM catalogo_rutinas_preventivas_flota
                WHERE empresa_id = %s AND tipologia_referencia = %s AND nombre_rutina = %s
                LIMIT 1 FOR UPDATE
            """, (empresa_id, tipologia_ref, nombre_rutina))
            row_exist = cur.fetchone()

            if row_exist:
                cur.execute("""
                    UPDATE catalogo_rutinas_preventivas_flota
                    SET sistema = %s, rango_km_referencia = %s, rango_tiempo_referencia = %s,
                        frecuencia_km = %s, frecuencia_dias = %s, descripcion_rutina = %s,
                        es_personalizada = 1, activo = 1
                    WHERE id = %s AND empresa_id = %s
                """, (
                    sistema, rango_km_txt, rango_tiempo_txt, freq_km, freq_dias,
                    descripcion, row_exist['id'], empresa_id
                ))
                id_cat = row_exist['id']
            else:
                cur.execute("""
                    INSERT INTO catalogo_rutinas_preventivas_flota (
                        empresa_id, empresa, tipologia_referencia, sistema, nombre_rutina,
                        rango_km_referencia, rango_tiempo_referencia, frecuencia_km, frecuencia_dias,
                        descripcion_rutina, es_personalizada, placas_aplicables, activo
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 1, '[]', 1)
                """, (
                    empresa_id, ctx_aud['empresa'], tipologia_ref, sistema, nombre_rutina,
                    rango_km_txt, rango_tiempo_txt, freq_km, freq_dias, descripcion
                ))
                id_cat = cur.lastrowid

            _registrar_auditoria_bqa(cur, ctx_aud, 'CREAR_RUTINA_PREVENTIVA_PERSONALIZADA', {
                'id_rutina_catalogo': id_cat,
                'tipologia_referencia': tipologia_ref,
                'nombre_rutina': nombre_rutina,
                'frecuencia_km': freq_km,
                'frecuencia_dias': freq_dias
            })

            mysql.connection.commit()
            flash(f'Rutina personalizada "{nombre_rutina}" agregada a la lista de selección.', 'success')
            break

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            flash(f'Error al registrar rutina personalizada: {str(e)}', 'danger')
            break
        finally:
            if cur:
                cur.close()

    return redirect(url_for('mantenimiento_flota.linea_base', tipologia=tipologia_ref, tab='configurar'))


@bp_modulo_mantenimiento_flota.route('/linea_base/editar_empalme', methods=['POST'])
@login_required_custom
@mantenimiento_flota_required
def editar_empalme_preventivo():
    id_emp_raw = request.form.get('id_empalme', '').strip()
    modo_empalme = request.form.get('modo_empalme', 'META_DIRECTA').strip().upper()
    f_km_raw = request.form.get('frecuencia_km', '').strip()
    f_dias_raw = request.form.get('frecuencia_dias', '').strip()
    ult_fecha_raw = request.form.get('ultima_fecha_realizada', '').strip()
    ult_km_raw = request.form.get('ultimo_km_realizado', '').strip()
    prox_fecha_raw = request.form.get('fecha_ejecucion', '').strip()
    prox_km_raw = request.form.get('km_ejecucion', '').strip()

    if not id_emp_raw.isdigit():
        flash('Identificador de rutina asignada inválido.', 'danger')
        return redirect(url_for('mantenimiento_flota.linea_base', tab='asignadas'))

    id_empalme = int(id_emp_raw)
    f_km = int(float(f_km_raw)) if f_km_raw and float(f_km_raw) > 0 else None
    f_dias = int(float(f_dias_raw)) if f_dias_raw and float(f_dias_raw) > 0 else None

    ult_fecha_dt = datetime.strptime(ult_fecha_raw, '%Y-%m-%d').date() if ult_fecha_raw else None
    ult_km_val = float(ult_km_raw) if ult_km_raw != '' else None
    prox_fecha_dt = datetime.strptime(prox_fecha_raw, '%Y-%m-%d').date() if prox_fecha_raw else None
    prox_km_val = float(prox_km_raw) if prox_km_raw != '' else None

    ahora_str = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            ctx_aud = _obtener_contexto_auditoria(cur)
            empresa_id = ctx_aud['empresa_id']

            cur.execute("""
                SELECT id, placa, tipo, sistema, nombre_rutina, id_orden_activa
                FROM rutinas_empalme_preventivo_flota
                WHERE id = %s AND empresa_id = %s
                FOR UPDATE
            """, (id_empalme, empresa_id))
            emp_row = cur.fetchone()
            if not emp_row:
                mysql.connection.rollback()
                flash('El registro solicitado no existe en su empresa.', 'warning')
                return redirect(url_for('mantenimiento_flota.linea_base', tab='asignadas'))

            if modo_empalme == 'ULTIMA_VEZ':
                fecha_ejec = (ult_fecha_dt + timedelta(days=f_dias)) if (ult_fecha_dt and f_dias) else prox_fecha_dt
                km_ejec = round(ult_km_val + f_km, 2) if (ult_km_val is not None and f_km) else prox_km_val
            else:
                fecha_ejec = prox_fecha_dt
                km_ejec = prox_km_val
                ult_fecha_dt = None
                ult_km_val = None

            if fecha_ejec is None and km_ejec is None:
                mysql.connection.rollback()
                flash('Debe definir al menos una fecha o kilometraje válido para la rutina.', 'warning')
                return redirect(url_for('mantenimiento_flota.linea_base', tab='asignadas'))

            id_orden_vinc = emp_row.get('id_orden_activa')
            nuevo_estado_emp = 'activo'

            if modo_empalme == 'META_DIRECTA' and fecha_ejec is not None:
                orden_abierta_valida = False
                if id_orden_vinc:
                    cur.execute("""
                        SELECT id, estado FROM maestra_mantenimiento_flota
                        WHERE id = %s AND empresa_id = %s
                        FOR UPDATE
                    """, (id_orden_vinc, empresa_id))
                    row_ord_lock = cur.fetchone()
                    if row_ord_lock and str(row_ord_lock['estado']).lower() in ('solicitado', 'programado', 'en_mantenimiento'):
                        orden_abierta_valida = True
                        if str(row_ord_lock['estado']).lower() in ('solicitado', 'programado'):
                            cur.execute("""
                                UPDATE maestra_mantenimiento_flota
                                SET fecha_programada = %s, fecha_fin_programada = %s, estado = 'programado'
                                WHERE id = %s AND empresa_id = %s
                            """, (fecha_ejec, fecha_ejec, id_orden_vinc, empresa_id))
                        nuevo_estado_emp = 'en_orden'

                if not orden_abierta_valida:
                    tel_map = _obtener_telemetria_actual_por_placa(cur, empresa_id)
                    km_act_vh = float(tel_map.get(emp_row['placa'], {}).get('km_actual', 0.0) or 0.0)
                    cur.execute("""
                        INSERT INTO maestra_mantenimiento_flota (
                            empresa, empresa_id, placa, tipo, fecha, fecha_programada, fecha_fin_programada,
                            usuario_que_solicita, kilometraje_al_solicitar, origen_solicitud, sistema,
                            tipo_de_mantenimiento, detalle_repuesto_insumo, cantidad, estado, id_empalme_preventivo
                        ) VALUES (
                            %s, %s, %s, %s, %s, %s, %s,
                            %s, %s, 'PREVENTIVO', %s,
                            'Preventivo', %s, 1, 'programado', %s
                        )
                    """, (
                        ctx_aud['empresa'], empresa_id, emp_row['placa'], emp_row['tipo'],
                        ahora_str, fecha_ejec, fecha_ejec, ctx_aud['usuario'], km_act_vh,
                        emp_row['sistema'], f"[PROGRAMACIÓN PREVENTIVA] {emp_row['nombre_rutina']}", id_empalme
                    ))
                    id_orden_vinc = int(cur.lastrowid)
                    nuevo_estado_emp = 'en_orden'
            elif id_orden_vinc:
                cur.execute("""
                    SELECT estado FROM maestra_mantenimiento_flota
                    WHERE id = %s AND empresa_id = %s LIMIT 1
                """, (id_orden_vinc, empresa_id))
                r_st = cur.fetchone()
                if r_st and str(r_st['estado']).lower() in ('solicitado', 'programado', 'en_mantenimiento'):
                    nuevo_estado_emp = 'en_orden'
                else:
                    id_orden_vinc = None

            cur.execute("""
                UPDATE rutinas_empalme_preventivo_flota
                SET frecuencia_km = %s,
                    frecuencia_dias = %s,
                    modo_empalme = %s,
                    ultima_fecha_realizada = %s,
                    ultimo_km_realizado = %s,
                    fecha_ejecucion = %s,
                    km_ejecucion = %s,
                    estado_empalme = %s,
                    id_orden_activa = %s
                WHERE id = %s AND empresa_id = %s
            """, (
                f_km, f_dias, modo_empalme, ult_fecha_dt, ult_km_val,
                fecha_ejec, km_ejec, nuevo_estado_emp, id_orden_vinc,
                id_empalme, empresa_id
            ))

            _registrar_auditoria_bqa(cur, ctx_aud, 'EDITAR_EMPALME_PREVENTIVO_VEHICULO', {
                'id_empalme': id_empalme,
                'placa': emp_row['placa'],
                'nombre_rutina': emp_row['nombre_rutina'],
                'modo_empalme': modo_empalme,
                'fecha_ejecucion': fecha_ejec,
                'km_ejecucion': km_ejec
            })

            mysql.connection.commit()
            flash(f'Parámetros actualizados para "{emp_row["nombre_rutina"]}" en el vehículo {emp_row["placa"]}.', 'success')
            break

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            flash(f'Error al actualizar la rutina asignada: {str(e)}', 'danger')
            break
        finally:
            if cur:
                cur.close()

    return redirect(url_for('mantenimiento_flota.linea_base', tab='asignadas'))


@bp_modulo_mantenimiento_flota.route('/linea_base/eliminar_empalme', methods=['POST'])
@login_required_custom
@mantenimiento_flota_required
def eliminar_empalme_preventivo():
    id_emp_raw = request.form.get('id_empalme', '').strip()
    placa_limpiar = request.form.get('placa_completa', '').strip().upper()

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            ctx_aud = _obtener_contexto_auditoria(cur)
            empresa_id = ctx_aud['empresa_id']

            if placa_limpiar:
                cur.execute("""
                    SELECT id, id_rutina_catalogo, id_orden_activa
                    FROM rutinas_empalme_preventivo_flota
                    WHERE empresa_id = %s AND placa = %s
                    FOR UPDATE
                """, (empresa_id, placa_limpiar))
                filas = cur.fetchall()
                if not filas:
                    mysql.connection.rollback()
                    flash('No se encontraron rutinas asignadas para esa placa.', 'warning')
                    return redirect(url_for('mantenimiento_flota.linea_base', tab='asignadas'))

                ordenes_cancelar = [int(f['id_orden_activa']) for f in filas if f.get('id_orden_activa')]
                if ordenes_cancelar:
                    fmt_o = ','.join(['%s'] * len(ordenes_cancelar))
                    cur.execute(f"""
                        DELETE FROM maestra_mantenimiento_flota
                        WHERE empresa_id = %s AND id IN ({fmt_o}) AND estado IN ('solicitado', 'programado')
                    """, tuple([empresa_id] + ordenes_cancelar))

                cur.execute(
                    "DELETE FROM rutinas_empalme_preventivo_flota WHERE empresa_id = %s AND placa = %s",
                    (empresa_id, placa_limpiar)
                )

                cats_afectadas = {int(f['id_rutina_catalogo']) for f in filas if f.get('id_rutina_catalogo')}
                for id_cat in cats_afectadas:
                    cur.execute("""
                        SELECT placa FROM rutinas_empalme_preventivo_flota
                        WHERE empresa_id = %s AND id_rutina_catalogo = %s
                    """, (empresa_id, id_cat))
                    pl_rest = sorted([str(x['placa']).upper().strip() for x in cur.fetchall()])
                    cur.execute("""
                        UPDATE catalogo_rutinas_preventivas_flota
                        SET placas_aplicables = %s
                        WHERE id = %s AND empresa_id = %s
                    """, (json.dumps(pl_rest), id_cat, empresa_id))

                _registrar_auditoria_bqa(cur, ctx_aud, 'ELIMINAR_TODAS_RUTINAS_VEHICULO', {
                    'placa': placa_limpiar,
                    'cantidad_eliminada': len(filas)
                })
                mysql.connection.commit()
                flash(f'Se retiraron todas las rutinas del vehículo {placa_limpiar}. Ahora está disponible nuevamente en la lista de configuración.', 'success')
                return redirect(url_for('mantenimiento_flota.linea_base', tab='configurar'))

            if not id_emp_raw.isdigit():
                mysql.connection.rollback()
                flash('Identificador de empalme no válido.', 'danger')
                return redirect(url_for('mantenimiento_flota.linea_base', tab='asignadas'))

            id_empalme = int(id_emp_raw)
            cur.execute("""
                SELECT id, id_rutina_catalogo, placa, nombre_rutina, id_orden_activa
                FROM rutinas_empalme_preventivo_flota
                WHERE id = %s AND empresa_id = %s
                FOR UPDATE
            """, (id_empalme, empresa_id))
            row_emp = cur.fetchone()
            if not row_emp:
                mysql.connection.rollback()
                flash('El registro de rutina asignada no existe en su empresa.', 'warning')
                return redirect(url_for('mantenimiento_flota.linea_base', tab='asignadas'))

            if row_emp.get('id_orden_activa'):
                cur.execute("""
                    DELETE FROM maestra_mantenimiento_flota
                    WHERE id = %s AND empresa_id = %s AND estado IN ('solicitado', 'programado')
                """, (row_emp['id_orden_activa'], empresa_id))

            cur.execute(
                "DELETE FROM rutinas_empalme_preventivo_flota WHERE id = %s AND empresa_id = %s",
                (id_empalme, empresa_id)
            )

            if row_emp.get('id_rutina_catalogo'):
                cur.execute("""
                    SELECT placa FROM rutinas_empalme_preventivo_flota
                    WHERE empresa_id = %s AND id_rutina_catalogo = %s
                """, (empresa_id, row_emp['id_rutina_catalogo']))
                placas_restantes = sorted([str(x['placa']).upper().strip() for x in cur.fetchall()])
                cur.execute("""
                    UPDATE catalogo_rutinas_preventivas_flota
                    SET placas_aplicables = %s
                    WHERE id = %s AND empresa_id = %s
                """, (json.dumps(placas_restantes), row_emp['id_rutina_catalogo'], empresa_id))

            _registrar_auditoria_bqa(cur, ctx_aud, 'ELIMINAR_EMPALME_PREVENTIVO', {
                'id_empalme': id_empalme,
                'placa': row_emp['placa'],
                'nombre_rutina': row_emp['nombre_rutina']
            })

            mysql.connection.commit()
            flash(f'Rutina "{row_emp["nombre_rutina"]}" retirada del vehículo {row_emp["placa"]}.', 'success')
            break

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            flash(f'Error al retirar rutina asignada: {str(e)}', 'danger')
            break
        finally:
            if cur:
                cur.close()

    return redirect(url_for('mantenimiento_flota.linea_base', tab='asignadas'))


@bp_modulo_mantenimiento_flota.route('/linea_base/eliminar_catalogo', methods=['POST'])
@login_required_custom
@mantenimiento_flota_required
def eliminar_rutina_catalogo():
    id_rutina_raw = request.form.get('id_rutina_catalogo', '').strip()
    if not id_rutina_raw.isdigit():
        flash('Identificador de rutina personalizada no válido.', 'danger')
        return redirect(url_for('mantenimiento_flota.linea_base', tab='configurar'))

    id_rutina = int(id_rutina_raw)
    tipologia_retorno = 'PERSONALIZADA'

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            ctx_aud = _obtener_contexto_auditoria(cur)
            empresa_id = ctx_aud['empresa_id']

            cur.execute("""
                SELECT id, nombre_rutina, tipologia_referencia
                FROM catalogo_rutinas_preventivas_flota
                WHERE id = %s AND empresa_id = %s FOR UPDATE
            """, (id_rutina, empresa_id))
            row_r = cur.fetchone()
            if not row_r:
                mysql.connection.rollback()
                flash('La rutina seleccionada no existe en su empresa.', 'warning')
                return redirect(url_for('mantenimiento_flota.linea_base', tab='configurar'))

            tipologia_retorno = row_r.get('tipologia_referencia') or 'PERSONALIZADA'

            cur.execute(
                "DELETE FROM catalogo_rutinas_preventivas_flota WHERE id = %s AND empresa_id = %s",
                (id_rutina, empresa_id)
            )

            _registrar_auditoria_bqa(cur, ctx_aud, 'ELIMINAR_RUTINA_PERSONALIZADA_EMPRESA', {
                'id_rutina_catalogo': id_rutina,
                'nombre_rutina': row_r['nombre_rutina']
            })

            mysql.connection.commit()
            flash(f'Rutina personalizada "{row_r["nombre_rutina"]}" eliminada.', 'success')
            break

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            flash(f'Error al eliminar rutina personalizada: {str(e)}', 'danger')
            break
        finally:
            if cur:
                cur.close()

    return redirect(url_for('mantenimiento_flota.linea_base', tipologia=tipologia_retorno, tab='configurar'))


# ==============================================================================
# 3. CALENDARIO DE PROGRAMACIÓN Y DISPONIBILIDAD OPERATIVA DE LA FLOTA
# ==============================================================================
@bp_modulo_mantenimiento_flota.route('/calendario', methods=['GET'])
@login_required_custom
@mantenimiento_flota_required
def calendario_programacion():
    empresa_id = _obtener_empresa_id_sesion()
    hoy = datetime.now().date()

    try:
        anio = int(request.args.get('anio', hoy.year))
        mes = int(request.args.get('mes', hoy.month))
        if mes < 1 or mes > 12:
            mes = hoy.month
        if anio < 2020 or anio > 2100:
            anio = hoy.year
    except ValueError:
        anio, mes = hoy.year, hoy.month

    primer_dia_mes = date(anio, mes, 1)
    ultimo_dia_num = calendar.monthrange(anio, mes)[1]
    ultimo_dia_mes = date(anio, mes, ultimo_dia_num)

    if mes == 1:
        mes_ant, anio_ant = 12, anio - 1
    else:
        mes_ant, anio_ant = mes - 1, anio

    if mes == 12:
        mes_sig, anio_sig = 1, anio + 1
    else:
        mes_sig, anio_sig = mes + 1, anio

    mysql.connection.commit()
    cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
    try:
        resumen_operativo = _obtener_resumen_operativo_hoy(cur, empresa_id)
        total_flota = resumen_operativo['total_flota']

        cur.execute("""
            SELECT placa, tipo, referencia
            FROM vehiculos
            WHERE id_empresa = %s AND LOWER(COALESCE(propiedad, 'propio')) != 'tercero'
            ORDER BY placa ASC
        """, (empresa_id,))
        vehiculos_flota = cur.fetchall()

        cur.execute("""
            SELECT id, placa, tipo, fecha, fecha_programada,
                   COALESCE(fecha_fin_programada, fecha_programada) AS fecha_fin_efectiva,
                   orden_de_servicio_nro, origen_solicitud, sistema, tipo_de_mantenimiento,
                   valor_repuesto_insumo_unit, detalle_repuesto_insumo, cantidad,
                   valor_mano_de_obra, valor_total, proveedor_que_ejecuta,
                   id_proveedor_que_ejecuta, estado, id_empalme_preventivo
            FROM maestra_mantenimiento_flota
            WHERE empresa_id = %s
              AND (
                    (fecha_programada IS NOT NULL AND fecha_programada <= %s AND COALESCE(fecha_fin_programada, fecha_programada) >= %s)
                    OR (fecha_programada IS NULL AND DATE(fecha) BETWEEN %s AND %s)
                    OR estado = 'en_mantenimiento'
                  )
            ORDER BY COALESCE(fecha_programada, DATE(fecha)) ASC, id ASC
        """, (empresa_id, ultimo_dia_mes, primer_dia_mes, primer_dia_mes, ultimo_dia_mes))
        ordenes_mes = cur.fetchall()

        cur.execute("""
            SELECT id, placa, tipo, fecha, kilometraje_al_solicitar, orden_de_servicio_nro,
                   origen_solicitud, sistema, tipo_de_mantenimiento, valor_repuesto_insumo_unit,
                   detalle_repuesto_insumo, cantidad, valor_mano_de_obra, valor_total,
                   proveedor_que_ejecuta, id_proveedor_que_ejecuta, estado, id_empalme_preventivo
            FROM maestra_mantenimiento_flota
            WHERE empresa_id = %s AND estado = 'solicitado' AND fecha_programada IS NULL
            ORDER BY fecha DESC
        """, (empresa_id,))
        ordenes_sin_fecha = []
        for osf in cur.fetchall():
            d_osf = dict(osf)
            d_osf['fecha_str'] = (
                d_osf['fecha'].strftime('%Y-%m-%d %H:%M')
                if hasattr(d_osf['fecha'], 'strftime') else str(d_osf['fecha'])
            )
            ordenes_sin_fecha.append(d_osf)

    finally:
        cur.close()

    cal_obj = calendar.Calendar(firstweekday=0)
    semanas_raw = cal_obj.monthdatescalendar(anio, mes)
    semanas_calendario = []

    programados_mes_ids = set()
    en_taller_mes_ids = set()

    for semana in semanas_raw:
        fila_dias = []
        for dia_dt in semana:
            en_mes = (dia_dt.month == mes)
            eventos_dia = []
            placas_indisponibles_dia = set()
            conteo_tipos_dia = {}

            for ord_row in ordenes_mes:
                est = str(ord_row.get('estado') or 'solicitado').lower()
                f_ini = ord_row.get('fecha_programada')
                f_fin = ord_row.get('fecha_fin_efectiva') or f_ini

                if not f_ini:
                    f_raw = ord_row.get('fecha')
                    f_base = f_raw.date() if isinstance(f_raw, datetime) else f_raw
                    if est == 'en_mantenimiento':
                        f_ini = min(f_base, hoy) if f_base else hoy
                        f_fin = max(f_base, hoy) if f_base else hoy
                    else:
                        f_ini = f_base
                        f_fin = f_base

                if f_ini and f_fin and f_ini <= dia_dt <= f_fin:
                    if en_mes:
                        if est in ('programado', 'solicitado'):
                            programados_mes_ids.add(ord_row['id'])
                        elif est == 'en_mantenimiento':
                            en_taller_mes_ids.add(ord_row['id'])

                    if est in ('programado', 'solicitado', 'en_mantenimiento'):
                        placas_indisponibles_dia.add(ord_row['placa'])
                        tp_key = str(ord_row.get('tipo') or 'Otro').upper().strip()
                        conteo_tipos_dia[tp_key] = conteo_tipos_dia.get(tp_key, 0) + 1

                    eventos_dia.append({
                        'id': ord_row['id'],
                        'placa': ord_row['placa'],
                        'tipo': ord_row.get('tipo') or '',
                        'sistema': ord_row.get('sistema') or '',
                        'detalle': ord_row.get('detalle_repuesto_insumo') or ord_row.get('sistema') or '',
                        'tipo_mantenimiento': ord_row.get('tipo_de_mantenimiento') or 'Preventivo',
                        'origen': ord_row.get('origen_solicitud') or 'PREVENTIVO',
                        'estado': est,
                        'fecha_programada': str(ord_row['fecha_programada']) if ord_row.get('fecha_programada') else '',
                        'fecha_fin_programada': str(ord_row['fecha_fin_efectiva']) if ord_row.get('fecha_fin_efectiva') else '',
                        'orden_nro': ord_row.get('orden_de_servicio_nro') or '',
                        'proveedor': ord_row.get('proveedor_que_ejecuta') or '',
                        'id_proveedor': ord_row.get('id_proveedor_que_ejecuta') or '',
                        'valor_unit': float(ord_row.get('valor_repuesto_insumo_unit') or 0),
                        'cantidad': float(ord_row.get('cantidad') or 1),
                        'mano_obra': float(ord_row.get('valor_mano_de_obra') or 0)
                    })

            ocupados_cnt = len(placas_indisponibles_dia)
            disponibles_dia = max(0, total_flota - ocupados_cnt)
            alerta_mismo_tipo = any(cnt >= 2 for cnt in conteo_tipos_dia.values())
            alerta_flota = (total_flota > 0 and (ocupados_cnt / total_flota) >= 0.35 and ocupados_cnt >= 2)

            fila_dias.append({
                'fecha_iso': dia_dt.strftime('%Y-%m-%d'),
                'dia_num': dia_dt.day,
                'en_mes': en_mes,
                'es_hoy': (dia_dt == hoy),
                'eventos': eventos_dia,
                'ocupados_count': ocupados_cnt,
                'disponibles_dia': disponibles_dia,
                'alerta_capacidad': (alerta_mismo_tipo or alerta_flota)
            })
        semanas_calendario.append(fila_dias)

    meses_es = _obtener_meses_es()
    nav_calendario = {
        'anio': anio,
        'mes': mes,
        'nombre_mes': meses_es.get(mes, 'Mes'),
        'anio_ant': anio_ant,
        'mes_ant': mes_ant,
        'anio_sig': anio_sig,
        'mes_sig': mes_sig,
        'programados_mes': len(programados_mes_ids),
        'en_taller_mes': len(en_taller_mes_ids)
    }

    nombre_usr = session.get('nombre', 'Controlador')

    return render_template(
        'C_modulo_mantenimiento_flota.html',
        active_view='calendario',
        nit=session.get('nit') or empresa_id,
        empresa=session.get('empresa'),
        usuario=nombre_usr,
        nombre=nombre_usr,
        perfil=session.get('nombre_perfil', session.get('perfil', 'Controlador')),
        url_volver_hub=_resolver_url_volver_hub(),
        hoy_str=hoy.strftime('%Y-%m-%d'),
        resumen_operativo=resumen_operativo,
        semanas_calendario=semanas_calendario,
        ordenes_sin_fecha=ordenes_sin_fecha,
        nav_calendario=nav_calendario,
        vehiculos_flota=vehiculos_flota
    )


@bp_modulo_mantenimiento_flota.route('/calendario/actualizar_orden', methods=['POST'])
@login_required_custom
@mantenimiento_flota_required
def actualizar_orden_calendario():
    id_orden_raw = request.form.get('id_orden', '').strip()
    nuevo_estado = request.form.get('estado_orden', 'programado').strip().lower()
    fecha_prog_raw = request.form.get('fecha_programada', '').strip()
    fecha_fin_raw = request.form.get('fecha_fin_programada', '').strip()

    orden_nro = request.form.get('orden_servicio_nro', '').strip()
    proveedor_ejec = request.form.get('proveedor_ejecuta', '').strip()
    id_proveedor = request.form.get('id_proveedor', '').strip()
    detalle_insumo = request.form.get('detalle_insumo', '').strip()
    km_cierre_raw = request.form.get('kilometraje_cierre', '').strip()

    mes_retorno = request.form.get('mes_retorno', '').strip()
    anio_retorno = request.form.get('anio_retorno', '').strip()

    if not id_orden_raw.isdigit():
        flash('Identificador de orden inválido.', 'danger')
        return redirect(url_for('mantenimiento_flota.calendario_programacion'))

    if nuevo_estado not in ('solicitado', 'programado', 'en_mantenimiento', 'ejecutado'):
        nuevo_estado = 'programado'

    id_orden = int(id_orden_raw)
    fecha_prog = fecha_prog_raw if fecha_prog_raw else None
    fecha_fin = fecha_fin_raw if fecha_fin_raw else fecha_prog
    if fecha_prog and fecha_fin and fecha_fin < fecha_prog:
        fecha_fin = fecha_prog

    try:
        valor_unit = float(request.form.get('valor_insumo', 0) or 0)
    except ValueError:
        valor_unit = 0.0

    try:
        cantidad = float(request.form.get('cantidad', 1) or 1)
    except ValueError:
        cantidad = 1.0

    try:
        mano_obra = float(request.form.get('valor_mano_obra', 0) or 0)
    except ValueError:
        mano_obra = 0.0

    subtotal_insumo = round(valor_unit * cantidad, 2)
    valor_total = round(subtotal_insumo + mano_obra, 2)

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            ctx_aud = _obtener_contexto_auditoria(cur)
            empresa_id = ctx_aud['empresa_id']

            cur.execute("""
                SELECT id, placa, estado, kilometraje_al_solicitar, id_empalme_preventivo
                FROM maestra_mantenimiento_flota
                WHERE id = %s AND empresa_id = %s
                FOR UPDATE
            """, (id_orden, empresa_id))
            ord_actual = cur.fetchone()

            if not ord_actual:
                mysql.connection.rollback()
                flash('La orden seleccionada no existe o no pertenece a su empresa.', 'danger')
                return redirect(url_for('mantenimiento_flota.calendario_programacion'))

            km_referencia_cierre = (
                float(km_cierre_raw)
                if km_cierre_raw != ''
                else float(ord_actual.get('kilometraje_al_solicitar') or 0.0)
            )

            cur.execute("""
                UPDATE maestra_mantenimiento_flota
                SET fecha_programada = %s,
                    fecha_fin_programada = %s,
                    kilometraje_al_solicitar = %s,
                    orden_de_servicio_nro = %s,
                    proveedor = %s,
                    proveedor_que_ejecuta = %s,
                    id_proveedor_que_ejecuta = %s,
                    detalle_repuesto_insumo = %s,
                    valor_repuesto_insumo_unit = %s,
                    cantidad = %s,
                    valor_repuesto_insumo = %s,
                    valor_mano_de_obra = %s,
                    valor_total = %s,
                    estado = %s
                WHERE id = %s AND empresa_id = %s
            """, (
                fecha_prog, fecha_fin, km_referencia_cierre,
                orden_nro or None, proveedor_ejec or None,
                proveedor_ejec or None, id_proveedor or None, detalle_insumo,
                valor_unit, cantidad, subtotal_insumo, mano_obra, valor_total,
                nuevo_estado, id_orden, empresa_id
            ))

            ciclo_renovado_info = None
            id_emp = ord_actual.get('id_empalme_preventivo')

            if id_emp:
                cur.execute("""
                    SELECT id, frecuencia_km, frecuencia_dias
                    FROM rutinas_empalme_preventivo_flota
                    WHERE id = %s AND empresa_id = %s
                    FOR UPDATE
                """, (id_emp, empresa_id))
                emp_row = cur.fetchone()

                if emp_row:
                    if nuevo_estado == 'ejecutado':
                        tel_map = _obtener_telemetria_actual_por_placa(cur, empresa_id)
                        km_vivo = tel_map.get(str(ord_actual['placa']).upper().strip(), {}).get('km_actual', 0.0)
                        km_base_nuevo = max(km_referencia_cierre, float(km_vivo or 0.0))
                        fecha_cierre_dt = datetime.now().date()
                        if fecha_fin:
                            try:
                                f_fin_dt = datetime.strptime(fecha_fin, '%Y-%m-%d').date()
                                if f_fin_dt <= fecha_cierre_dt:
                                    fecha_cierre_dt = f_fin_dt
                            except Exception:
                                pass

                        f_km = int(emp_row['frecuencia_km']) if emp_row.get('frecuencia_km') else None
                        f_dias = int(emp_row['frecuencia_dias']) if emp_row.get('frecuencia_dias') else None

                        prox_fecha = (fecha_cierre_dt + timedelta(days=f_dias)) if f_dias else None
                        prox_km = round(km_base_nuevo + f_km, 2) if f_km else None
                        nuevo_est_emp = 'activo' if (prox_fecha or prox_km) else 'completado_unico'

                        cur.execute("""
                            UPDATE rutinas_empalme_preventivo_flota
                            SET modo_empalme = 'ULTIMA_VEZ',
                                ultima_fecha_realizada = %s,
                                ultimo_km_realizado = %s,
                                fecha_ejecucion = %s,
                                km_ejecucion = %s,
                                estado_empalme = %s,
                                id_orden_activa = NULL
                            WHERE id = %s AND empresa_id = %s
                        """, (
                            fecha_cierre_dt, km_base_nuevo, prox_fecha, prox_km,
                            nuevo_est_emp, id_emp, empresa_id
                        ))
                        ciclo_renovado_info = {
                            'id_empalme': id_emp,
                            'proxima_fecha': str(prox_fecha) if prox_fecha else None,
                            'proximo_km': prox_km
                        }
                    else:
                        cur.execute("""
                            UPDATE rutinas_empalme_preventivo_flota
                            SET estado_empalme = 'en_orden', id_orden_activa = %s
                            WHERE id = %s AND empresa_id = %s
                        """, (id_orden, id_emp, empresa_id))

            _registrar_auditoria_bqa(cur, ctx_aud, 'ACTUALIZAR_ORDEN_CALENDARIO_MANTENIMIENTO', {
                'id_orden': id_orden,
                'placa': ord_actual['placa'],
                'estado_anterior': ord_actual.get('estado'),
                'estado_nuevo': nuevo_estado,
                'fecha_programada': fecha_prog,
                'fecha_fin_programada': fecha_fin,
                'valor_total': valor_total,
                'ciclo_preventivo_renovado': ciclo_renovado_info
            })

            mysql.connection.commit()

            if ciclo_renovado_info:
                flash(
                    f'Orden #{id_orden} ({ord_actual["placa"]}) cerrada como EJECUTADA. '
                    f'El conteo del próximo ciclo preventivo inició automáticamente desde este registro.',
                    'success'
                )
            else:
                flash(
                    f'Programación de la orden #{id_orden} ({ord_actual["placa"]}) actualizada a "{nuevo_estado.upper()}".',
                    'success'
                )
            break

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            flash(f'Error al actualizar la orden en el calendario: {str(e)}', 'danger')
            break
        finally:
            if cur:
                cur.close()

    if anio_retorno.isdigit() and mes_retorno.isdigit():
        return redirect(url_for(
            'mantenimiento_flota.calendario_programacion',
            anio=int(anio_retorno),
            mes=int(mes_retorno)
        ))
    return redirect(url_for('mantenimiento_flota.calendario_programacion'))


@bp_modulo_mantenimiento_flota.route('/calendario/eliminar_orden', methods=['POST'])
@login_required_custom
@mantenimiento_flota_required
def eliminar_orden_mantenimiento():
    id_orden_raw = request.form.get('id_orden', '').strip()
    if not id_orden_raw.isdigit():
        flash('Identificador de orden no válido.', 'danger')
        return redirect(url_for('mantenimiento_flota.calendario_programacion'))

    id_orden = int(id_orden_raw)

    for intento in range(3):
        cur = None
        try:
            cur = mysql.connection.cursor(MySQLdb.cursors.DictCursor)
            ctx_aud = _obtener_contexto_auditoria(cur)
            empresa_id = ctx_aud['empresa_id']

            cur.execute("""
                SELECT id, placa, sistema, estado, id_empalme_preventivo
                FROM maestra_mantenimiento_flota
                WHERE id = %s AND empresa_id = %s
                FOR UPDATE
            """, (id_orden, empresa_id))
            ord_row = cur.fetchone()
            if not ord_row:
                mysql.connection.rollback()
                flash('La orden no existe o no pertenece a su empresa.', 'warning')
                return redirect(url_for('mantenimiento_flota.calendario_programacion'))

            if str(ord_row.get('estado') or '').lower() == 'ejecutado':
                mysql.connection.rollback()
                flash('No se permite eliminar una orden ya ejecutada en el historial de mantenimiento.', 'warning')
                return redirect(url_for('mantenimiento_flota.calendario_programacion'))

            if ord_row.get('id_empalme_preventivo'):
                cur.execute("""
                    UPDATE rutinas_empalme_preventivo_flota
                    SET estado_empalme = 'activo', id_orden_activa = NULL
                    WHERE id = %s AND empresa_id = %s
                """, (ord_row['id_empalme_preventivo'], empresa_id))

            cur.execute(
                "DELETE FROM maestra_mantenimiento_flota WHERE id = %s AND empresa_id = %s",
                (id_orden, empresa_id)
            )

            _registrar_auditoria_bqa(cur, ctx_aud, 'ELIMINAR_ORDEN_MANTENIMIENTO', {
                'id_orden_eliminada': id_orden,
                'placa': ord_row['placa'],
                'sistema': ord_row['sistema'],
                'estado_previo': ord_row['estado']
            })

            mysql.connection.commit()
            flash(f'Orden #{id_orden} del vehículo {ord_row["placa"]} cancelada y retirada del calendario.', 'success')
            break

        except Exception as e:
            mysql.connection.rollback()
            if _es_error_concurrencia(e) and intento < 2:
                time.sleep(0.4 * (intento + 1))
                continue
            flash(f'Error al cancelar la orden: {str(e)}', 'danger')
            break
        finally:
            if cur:
                cur.close()

    return redirect(url_for('mantenimiento_flota.calendario_programacion'))


# ==============================================================================
# CABECERAS HTTP ANTI-CACHÉ TRANSACCIONAL EN RESPUESTAS DEL BLUEPRINT (LEY 5)
# ==============================================================================
@bp_modulo_mantenimiento_flota.after_request
def aplicar_cabeceras_anticache_mantenimiento_flota(response):
    """
    Garantiza cabeceras HTTP anti-caché en vistas HTML y respuestas JSON del
    Tablero de Mantenimiento de Flota, Línea Base y Calendario en tiempo real.
    """
    content_type = response.headers.get('Content-Type', '')
    if 'application/json' in content_type or 'text/html' in content_type:
        response.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        response.headers['Pragma'] = 'no-cache'
        response.headers['Expires'] = '0'
    return response
