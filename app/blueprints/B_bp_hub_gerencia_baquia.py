# MÓDULO: GERENCIA | SUBMÓDULO: HUB_BAQUIA | CONDICIÓN: OBLIGATORIO | TIPO: 1
# app/blueprints/B_bp_hub_gerencia_baquia.py
from flask import Blueprint, render_template, session, redirect, url_for, flash
from app.utils import login_required_custom

B_bp_hub_gerencia_baquia = Blueprint('B_bp_hub_gerencia_baquia', __name__)


def _obtener_matriz_unidades_negocio():
    """
    Arquitectura Data-Driven: Centraliza la estructura de Unidades de Negocio (UN)
    para Baquía-ems SAS. Resuelve únicamente endpoints canónicos registrados en Flask
    y marca como 'proximamente' los módulos administrativos retirados para evitar BuildError.
    """
    return [
        {
            "unidad": "UN BQA-ONE (DIVISIÓN SOFTWARE)",
            "color": "primary",
            "icono": "💻",
            "submodulos": [
                {
                    "nombre": "GESTIÓN CLIENTES BQA-ONE",
                    "endpoint": "bp_901811727_main.panel_admin",
                    "icono": "🏢",
                    "descripcion": "Administración central de empresas clientes, asignación de paquetes y gestión de usuarios.",
                    "estado": "activo"
                },
                {
                    "nombre": "MONITOREO BQA-ONE",
                    "endpoint": "bp_901811727_main.panel_audit",
                    "icono": "👁️",
                    "descripcion": "Bitácora en tiempo real (Audit.log), diagnóstico de latencia y health check del servidor.",
                    "estado": "activo"
                }
            ]
        },
        {
            "unidad": "UN ENERGÉTICO",
            "color": "success",
            "icono": "⚡",
            "submodulos": [
                {
                    "nombre": "GESTIÓN ENERGÉTICA",
                    "endpoint": "bp_901811727_main.panel_energia",
                    "icono": "🔥",
                    "descripcion": "Control operativo de GLP, validación de tanqueos con fotos testigo, kárdex y benchmarking.",
                    "estado": "activo"
                }
            ]
        },
        {
            "unidad": "UN OPERACIONES",
            "color": "warning",
            "icono": "⚙️",
            "submodulos": [
                {
                    "nombre": "GESTIÓN DE MANTENIMIENTO CLIENTES",
                    "endpoint": "controlador_mantenimiento.vista_controlador",
                    "icono": "🔧",
                    "descripcion": "Programación de visitas en campo, actas de inspección técnica y certificación de clientes.",
                    "estado": "activo"
                }
            ]
        },
        {
            "unidad": "ADMINISTRACIÓN BAQUÍA-EMS SAS (CONTROL Y GESTIÓN)",
            "color": "info",
            "icono": "🏛️",
            "submodulos": [
                {
                    "nombre": "Nómina y RRHH",
                    "endpoint": None,
                    "icono": "👥",
                    "descripcion": "Gestión de personal, control de asistencia y nómina interna.",
                    "estado": "proximamente"
                },
                {
                    "nombre": "Contabilidad y Finanzas",
                    "endpoint": None,
                    "icono": "📊",
                    "descripcion": "Balances, registros contables y estados financieros.",
                    "estado": "proximamente"
                },
                {
                    "nombre": "Facturación y Cartera",
                    "endpoint": None,
                    "icono": "🧾",
                    "descripcion": "Emisión de facturas electrónicas y control de cuentas por cobrar.",
                    "estado": "proximamente"
                },
                {
                    "nombre": "Gestión de Ventas",
                    "endpoint": None,
                    "icono": "📈",
                    "descripcion": "Gestión comercial corporativa, cotizaciones y CRM de clientes.",
                    "estado": "proximamente"
                }
            ]
        },
        {
            "unidad": "ADMINISTRACIÓN BAQUÍA-EMS SAS (OPERADORES EN PISO)",
            "color": "dark",
            "icono": "🛠️",
            "submodulos": [
                {
                    "nombre": "Operador Contable",
                    "endpoint": None,
                    "icono": "📉",
                    "descripcion": "Ingreso de registros diarios y causaciones contables.",
                    "estado": "proximamente"
                },
                {
                    "nombre": "Operador de Facturación",
                    "endpoint": None,
                    "icono": "🖨️",
                    "descripcion": "Generación operativa de pre-facturas y notas.",
                    "estado": "proximamente"
                },
                {
                    "nombre": "Operador de Ventas",
                    "endpoint": None,
                    "icono": "🛒",
                    "descripcion": "Ejecución comercial y registro de cotizaciones en piso.",
                    "estado": "proximamente"
                }
            ]
        },
        {
            "unidad": "FUTURAS UNIDADES DE NEGOCIO (PROYECCIÓN)",
            "color": "secondary",
            "icono": "🚀",
            "submodulos": [
                {
                    "nombre": "CONSTRUCCIÓN DE OBRAS",
                    "endpoint": None,
                    "icono": "🏗️",
                    "descripcion": "Gestión de proyectos de infraestructura civil, montajes electromecánicos y obras industriales.",
                    "estado": "proximamente"
                },
                {
                    "nombre": "MANTENIMIENTO",
                    "endpoint": None,
                    "icono": "🔧",
                    "descripcion": "Servicios técnicos integrales de mantenimiento preventivo y correctivo para clientes.",
                    "estado": "proximamente"
                }
            ]
        }
    ]


@B_bp_hub_gerencia_baquia.route('/hub_gerencia_baquia.html')
@login_required_custom
def hub_gerencia():
    perfil = str(session.get('nombre_perfil') or session.get('perfil') or '').strip().lower()
    empresa_id = str(session.get('empresa_id') or session.get('nit') or '').strip()

    perfiles_autorizados = {'gerente_bqa', 'webmaster', 'webmaster_admin', 'admin_general'}
    if empresa_id != '901811727' or perfil not in perfiles_autorizados:
        flash("Acceso denegado: No posees privilegios gerenciales corporativos.", "danger")
        return redirect(url_for('index'))

    unidades_negocio = _obtener_matriz_unidades_negocio()
    nombre_usr = session.get('nombre', 'Gerente General')

    return render_template(
        'B_hub_gerencia_baquia.html',
        nombre=nombre_usr,
        usuario=nombre_usr,
        empresa=session.get('empresa', 'Baquía-ems SAS'),
        nit=empresa_id,
        unidades_negocio=unidades_negocio
    )


@B_bp_hub_gerencia_baquia.after_request
def aplicar_cabeceras_anticache_hub_gerencia(response):
    content_type = response.headers.get('Content-Type', '')
    if 'text/html' in content_type:
        response.headers['Cache-Control'] = 'no-store, no-cache, must-revalidate, max-age=0'
        response.headers['Pragma'] = 'no-cache'
        response.headers['Expires'] = '0'
    return response
