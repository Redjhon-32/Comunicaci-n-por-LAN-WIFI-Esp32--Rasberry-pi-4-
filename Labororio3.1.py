import network
import socket
import json
import time
from machine import I2C, Pin

# CREACION DEL SERVIDOR - IP RASBERRY 
SSID       = "DANIEL S"
PASSWORD   = "1007109983"
IP_RPI     = "192.168.1.45"   
PUERTO     = 5000

# CONEXION  SERVIDOR

wlan = network.WLAN(network.STA_IF)
wlan.active(True)
wlan.connect(SSID, PASSWORD)

print("=" * 40)
print("  ESP32 → Raspberry Pi  ")
print("=" * 40)
print("Conectando al WiFi", end="")

while not wlan.isconnected():
    print(".", end="")
    time.sleep(0.5)

print("\nWiFi conectado!")
print("IP del ESP32:", wlan.ifconfig()[0])

# Pines de i2c sensor lm75 y Boton 
i2c = I2C(0, scl=Pin(22), sda=Pin(21), freq=100000)
boton = Pin(25, Pin.IN, Pin.PULL_UP)
# Verificar que el LM75 responde en el bus
dispositivos = i2c.scan()
print("Dispositivos I2C:", [hex(d) for d in dispositivos])

LM75_ADDR = 0x48 

def leer_temperatura():
    """Lee la temperatura del LM75 y la retorna en °C."""
    data = i2c.readfrom_mem(LM75_ADDR, 0x00, 2)
    # Byte alto: parte entera | Byte bajo bit7: fracción 0.5°C
    temp = data[0] + (data[1] >> 7) * 0.5
    return temp

# Programa Principal 

numero_trama = 0

print(f"Enviando datos a {IP_RPI}:{PUERTO}")
print("─" * 40)

while True:
    try:
        temperatura = leer_temperatura()

        estado_boton = 0 if boton.value() else 1

       # Envio del dato por Trama
        trama = {
            "numero_trama":     numero_trama,
            "timestamp":        time.time() + 946684800,
            "valor_sensor":     temperatura,
            "control_hardware": estado_boton
        }

        # Enviar por socket TCP a la Raspberry Pi
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(1)
        s.connect((IP_RPI, PUERTO))
        s.sendall(json.dumps(trama).encode("utf-8"))
        s.close()

        print(f"[#{numero_trama:03d}] Enviado  {temperatura} °C - Botón: {estado_boton}")

    except OSError as e:
        print(f"[ERROR Red] {e}")
        # Reconectar WiFi si se cayó
        if not wlan.isconnected():
            print("Reconectando WiFi...")
            wlan.connect(SSID, PASSWORD)
            while not wlan.isconnected():
                time.sleep(0.5)
            print("WiFi reconectado:", wlan.ifconfig()[0])

    except Exception as e:
        print(f"[ERROR] {e}")

    numero_trama += 1
    time.sleep(2)