# MÓDULO: GAS | SUBMÓDULO: TAREA_JUEVES_PREVENTIVO | CONDICIÓN: OBLIGATORIO | TIPO: 1
# -*- coding: utf-8 -*-
import os
import sys
from datetime import datetime, timedelta, timezone
import MySQLdb
import MySQLdb.cursors
import requests
from dotenv import load_dotenv

# Garantizar resolución del paquete local `app` al ejecutarse desde cron o terminal
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from app import obtener_config_bd_entorno


def _obtener_token_telegram_glp():
    return (
        os.environ.get("TELEGRAM_TOKEN_GLP")
        or os.environ.get("TOKEN_TELEGRAM")
        or ""
    ).strip()


def enviar_telegram(chat_id, mensaje, token_telegram):
    if not token_telegram:
        print("❌ Error: TELEGRAM_TOKEN_GLP no configurado en variables de entorno.")
        return False

    try:
        url = f"https://api.telegram.org/bot{token_telegram}/sendMessage"
        # Parse mode Markdown permite negritas (*texto*) y cursivas (_texto_)
        resp = requests.post(
            url,
            data={"chat_id": chat_id, "text": mensaje, "parse_mode": "Markdown"},
            timeout=15
        )
        if resp.status_code == 200:
            print(f"✅ Mensaje enviado a {chat_id}")
            return True
        print(f"⚠️ Telegram rechazó el mensaje a {chat_id}: {resp.text}")
        return False
    except Exception as e:
        print(f"❌ Error enviando a {chat_id}: {e}")
        return False


def procesar_alertas():
    load_dotenv()
    cfg_bd = obtener_config_bd_entorno(cargar_env=False)
    token_telegram = _obtener_token_telegram_glp()

    # 1. FECHA Y HORA ACTUAL (Hora oficial Colombia UTC-5)
    ahora_colombia = datetime.now(timezone.utc) - timedelta(hours=5)
    hoy = ahora_colombia.date()
    dia_semana = hoy.weekday()  # 0=Lunes, 1=Martes, 2=Miércoles, 3=Jueves, 4=Viernes...

    print(
        f"🚀 INICIANDO AUDITORÍA DE GAS - {hoy} "
        f"| ENTORNO: {cfg_bd['entorno'].upper()} | BD: {cfg_bd['db']}"
    )

    if not token_telegram:
        print("❌ Error: No se encontró TELEGRAM_TOKEN_GLP en .env / os.environ. Abortando tarea.")
        return

    conn = None
    cur = None
    try:
        conn = MySQLdb.connect(
            host=cfg_bd["host"],
            user=cfg_bd["user"],
            passwd=cfg_bd["password"],
            db=cfg_bd["db"],
            port=cfg_bd["port"],
            charset="utf8mb4"
        )
        # Refresco de snapshot InnoDB (Ley 5)
        conn.commit()
        cur = conn.cursor(MySQLdb.cursors.DictCursor)

        # 2. SELECCIONAR USUARIOS CON TELEGRAM (Operadores o Admin)
        # Filtramos para que solo le llegue a quienes tienen telegram_id configurado
        sql_users = """
            SELECT nombre, telegram_id, empresa_id
            FROM usuarios
            WHERE telegram_id IS NOT NULL AND telegram_id != ''
              AND estatus = 'activo'
        """
        cur.execute(sql_users)
        operadores = cur.fetchall()

        for op in operadores:
            empresa_id = op['empresa_id']
            chat_id = op['telegram_id']
            nombre = op['nombre']

            # 3. BUSCAR GRANJAS ACTIVAS DE ESTA EMPRESA (Aislamiento Multi-Tenant Ley 1)
            sql_granjas = """
                SELECT ubicacion, dias_operacion, lote, `nivel tk-1` as nivel
                FROM cardex_glp
                WHERE estatus_lote = 'ACTIVO'
                  AND id_empresa = %s
            """
            cur.execute(sql_granjas, (empresa_id,))
            granjas = cur.fetchall()

            if not granjas:
                continue  # Si no tiene granjas activas, pasamos al siguiente usuario

            # 4. CONSTRUCCIÓN DEL MENSAJE (LÓGICA INTELIGENTE)
            mensaje = f"👋 Hola *{nombre}*,\n"
            mensaje += f"📅 *REPORTE DE ESTADO - {hoy}*\n"
            mensaje += "Aquí están tus lotes activos actualmente:\n\n"

            alerta_nivel_critico = False

            for g in granjas:
                nivel = g['nivel'] if g['nivel'] is not None else 0
                dias = g['dias_operacion']
                ubi = g['ubicacion']

                icono_nivel = "🟢"
                if nivel < 30:
                    icono_nivel = "🔴"
                    alerta_nivel_critico = True
                elif nivel < 50:
                    icono_nivel = "🟡"

                mensaje += f"📍 *{ubi}*\n"
                mensaje += f"   🔥 Días Calefacción: *{dias}*\n"
                mensaje += f"   {icono_nivel} Nivel Actual: *{nivel}%*\n\n"

            # 5. LÓGICA DEL JUEVES (El Cerebro del Script)
            if dia_semana == 3:  # JUEVES
                mensaje += "⚠️🚨 *¡AVISO IMPORTANTE DE JUEVES!* 🚨⚠️\n\n"
                mensaje += "Mañana es viernes. Por favor revisa tus niveles AHORA.\n"
                mensaje += "1️⃣ *Registra tu consumo hoy* para validar niveles.\n"
                mensaje += "2️⃣ Recuerda que el proveedor toma *24 horas* en despachar.\n"
                mensaje += "3️⃣ Los fines de semana solo despachan hasta las *11:00 AM*.\n\n"
                mensaje += "🚫 _¡No te arriesgues a quedarte sin gas el fin de semana!_ 🚫"

            elif alerta_nivel_critico:
                mensaje += "⚠️ *ALERTA DE NIVEL BAJO DETECTADA*\n"
                mensaje += "Tienes tanques por debajo del 30%. Solicita tu pedido con anticipación.\n"
                mensaje += "🚛 Recuerda: Tiempo de entrega = 24 horas."

            else:
                mensaje += "ℹ️ *Recordatorio:*\n"
                mensaje += "Registra tu consumo diario en la App para mantener el control.\n"
                mensaje += "🚛 Tiempo de suministro: 24 horas."

            # 6. ENVIAR
            enviar_telegram(chat_id, mensaje, token_telegram)

        print("🏁 Proceso de notificaciones finalizado.")

    except Exception as e:
        print(f"🔥 Error crítico en el script: {e}")
    finally:
        if cur:
            try:
                cur.close()
            except Exception:
                pass
        if conn:
            try:
                conn.close()
            except Exception:
                pass


if __name__ == "__main__":
    procesar_alertas()