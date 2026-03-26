import socket
import json
import time
import threading
import http.server
import socketserver
import queue
from collections import deque

# tamano de la cola 
TAMANO_COLA = 20
cola = queue.Queue(maxsize=TAMANO_COLA)

# Historial de la cola 
historial = deque(maxlen=TAMANO_COLA)

# recibir el ultimo dato de la cola 
ultimo_dato = {"numero_trama": None, "timestamp": None, "valor_sensor": None, "control_hardware": None}

# Candado (mutex) para proteger el acceso al Ãºltimo dato y al historial entre hilos
mutex_datos = threading.Lock()

# semaforo 
semaforo_recibir   = threading.Semaphore(1)  # permite recibir desde el inicio
semaforo_procesar  = threading.Semaphore(0)  # espera a que haya datos en la cola


# host de la esp32 1h

HOST_SOCKET = "0.0.0.0"
PUERTO_SOCKET = 5000

def hilo_socket():
    """Escucha conexiones TCP del ESP32 y mete cada trama JSON en la cola."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as servidor:
        servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        servidor.bind((HOST_SOCKET, PUERTO_SOCKET))
        servidor.listen(5)
        print(f"[Socket] Escuchando en {HOST_SOCKET}:{PUERTO_SOCKET}")

        while True:
            semaforo_recibir.acquire()

            try:
                conn, direccion = servidor.accept()
                print(f"[Socket] ConexiÃ³n de {direccion}")

                with conn:
                    datos_crudos = conn.recv(1024).decode("utf-8").strip()

                if not datos_crudos:
                    semaforo_recibir.release() 
                    continue
                trama = json.loads(datos_crudos)
                print(f"[Socket] Trama recibida: {trama}")

                # Si la cola estÃ¡ llena, sacar el elemento mÃ¡s antiguo para hacer espacio
                if cola.full():
                    cola.get_nowait()

                # Meter la nueva trama en la cola
                cola.put(trama)

                # SeÃ±alar al hilo procesador que hay datos listos
                semaforo_procesar.release()

            except json.JSONDecodeError as e:
                print(f"[Socket] JSON invÃ¡lido: {e}")
                semaforo_recibir.release()
            except Exception as e:
                print(f"[Socket] Error: {e}")
                semaforo_recibir.release()


# datos de la cola 2h

def hilo_procesador():
    """Toma tramas de la cola, actualiza el Ãºltimo dato y el historial compartido."""
    while True:
        # Esperar hasta que hilo_socket seÃ±ale que hay datos
        semaforo_procesar.acquire()

        try:
            # Sacar la trama mÃ¡s antigua de la cola (FIFO)
            trama = cola.get(timeout=2)

            # Proteger el acceso a las variables compartidas con el mutex
            with mutex_datos:
                # Actualizar el Ãºltimo dato visible en la web
                ultimo_dato["numero_trama"]    = trama.get("numero_trama")
                ultimo_dato["timestamp"]       = trama.get("timestamp")
                ultimo_dato["valor_sensor"]    = trama.get("valor_sensor")
                ultimo_dato["control_hardware"]= trama.get("control_hardware")

                # Agregar al historial circular (deque descarta el mÃ¡s viejo si llega a 20)
                historial.append({
                    "numero_trama":     trama.get("numero_trama"),
                    "timestamp":        trama.get("timestamp"),
                    "valor_sensor":     trama.get("valor_sensor"),
                    "control_hardware": trama.get("control_hardware")
                })

            # Marcar la tarea de la cola como terminada
            cola.task_done()

            # Mostrar en consola (igual que tu print del promedio)
            sensor = ultimo_dato["valor_sensor"]
            trama_n = ultimo_dato["numero_trama"]
            print(f"[Procesador] Trama #{trama_n} â€” Sensor: {sensor} Â°C â€” Historial: {len(historial)} registros")

        except queue.Empty:
            print("[Procesador] Cola vacÃ­a, esperando...")

        finally:
            # Liberar el semÃ¡foro de recepciÃ³n para aceptar la siguiente conexiÃ³n
            semaforo_recibir.release()

# 
# creacion servidor http  3h

HOST_HTTP = "0.0.0.0"
PUERTO_HTTP = 8080

class http_serverr(http.server.BaseHTTPRequestHandler):

    def do_GET(self):

        # principal: pÃ¡gina HTML 
        if self.path == "/" or self.path == "/index.html":
            with mutex_datos:
                sensor_val  = ultimo_dato["valor_sensor"]
                trama_num   = ultimo_dato["numero_trama"]
                ts          = ultimo_dato["timestamp"]
                control     = ultimo_dato["control_hardware"]

            # Formato  timestamp
            if ts is not None:
                try:
                    ts_str = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ts))
                except Exception:
                    ts_str = str(ts)
            else:
                ts_str = "Sin dato"

            sensor_str = f"{float(sensor_val):.2f} Â°C" if sensor_val is not None else "Sin dato"
            
#creacion del pagina web          
            html = f"""<!DOCTYPE html>
<html lang="es">
<head>
    <meta charset="UTF-8">
    <meta http-equiv="refresh" content="2">
    <title>Monitor LM75 - Raspberry Pi</title>
    <style>
        body {{
            font-family: Arial, sans-serif;
            background: #1e1e2e;
            color: #cdd6f4;
            text-align: center;
            padding: 2rem;
        }}
        .tarjeta {{
            background: #313244;
            border-radius: 14px;
            padding: 30px;
            display: inline-block;
            min-width: 360px;
            margin-top: 40px;
        }}
        h1 {{ color: #cba6f7; }}
        .valor-sensor {{ font-size: 3rem; color: #a6e3a1; font-weight: bold; }}
        .info {{ color: #89dceb; margin: 8px 0; }}
        label {{ color: #89b4fa; display: block; margin-top: 20px; }}
        input[type=range] {{ width: 90%; margin-top: 8px; accent-color: #cba6f7; }}
        table {{
            width: 100%;
            border-collapse: collapse;
            margin-top: 20px;
            font-size: 0.85rem;
        }}
        th {{ background: #45475a; padding: 8px; }}
        td {{ padding: 6px; border-bottom: 1px solid #45475a; }}
        tr:hover {{ background: #3e4051; }}
    </style>
</head>
<body>
    <div class="tarjeta">
        <h1>ï¸ Sensor LM75</h1>
        <div class="valor-sensor" id="sensor">{sensor_str}</div>
        <p class="info">Numero de paquete: <strong>{trama_num if trama_num is not None else "â€”"}</strong></p>
        <p class="info">Timestamp: <strong>{ts_str}</strong></p>
        <p class="info">Control boton: <strong>{control if control is not None else "â€”"}</strong></p>

        
        
        <div id="historial">
"""
            # Generar tabla del historial desde el servidor (sin JS extra)
            with mutex_datos:
                registros = list(historial)

            if registros:
                html += """
        <table>
            <tr>
                <th>Numero de paquete</th>
                <th>Timestamp</th>
                <th>Sensor (Â°C)</th>
                <th>Control</th>
            </tr>"""
                for r in reversed(registros):  # mÃ¡s reciente primero
                    ts_r = r.get("timestamp")
                    try:
                        ts_r_str = time.strftime("%H:%M:%S", time.localtime(ts_r)) if ts_r else "â€”"
                    except Exception:
                        ts_r_str = str(ts_r)
                    sv = r.get("valor_sensor")
                    sv_str = f"{float(sv):.2f}" if sv is not None else "â€”"
                    html += f"""
            <tr>
                <td>{r.get('numero_trama', 'â€”')}</td>
                <td>{ts_r_str}</td>
                <td>{sv_str}</td>
                <td>{r.get('control_hardware', 'â€”')}</td>
            </tr>"""
                html += "\n        </table>"
            else:
                html += "<p>AÃºn no hay registros en el historial.</p>"

            html += """
        </div>
    </div>
</body>
</html>"""

            cuerpo = html.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(cuerpo)))
            self.end_headers()
            self.wfile.write(cuerpo)

        # â”€â”€ Ruta /datos: devuelve el Ãºltimo dato en JSON (para consumo externo) â”€â”€
        elif self.path == "/datos":
            with mutex_datos:
                cuerpo = json.dumps(ultimo_dato).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(cuerpo)))
            self.end_headers()
            self.wfile.write(cuerpo)

        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, formato, *args):
        # Silenciar los logs automÃ¡ticos del servidor HTTP
        return


class ServidorHTTPHilos(socketserver.ThreadingMixIn, http.server.HTTPServer):
    """Servidor HTTP que maneja cada peticiÃ³n en su propio hilo."""
    daemon_threads = True


def http_server():
    """FunciÃ³n del hilo HTTP â€” nombre exacto solicitado."""
    try:
        srv = ServidorHTTPHilos((HOST_HTTP, PUERTO_HTTP), http_serverr)
        print(f"[HTTP] Servidor web en http://{HOST_HTTP}:{PUERTO_HTTP}/")
        srv.serve_forever()
    except Exception as e:
        print(f"[HTTP] Error iniciando servidor: {e}")


# â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
# PUNTO DE ENTRADA PRINCIPAL

if __name__ == "__main__":

    # Hilos 
    hilo_1 = threading.Thread(target=hilo_socket,    name="hilo_socket",    daemon=True)
    hilo_2 = threading.Thread(target=hilo_procesador,name="hilo_procesador",daemon=True)
    hilo_3 = threading.Thread(target=http_server,    name="http_server",    daemon=True)

    # Arrancar los hilos
    hilo_1.start()
    hilo_2.start()
    hilo_3.start()

    print("[Main] Sistema iniciado. Presiona Ctrl+C para detener.")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n[Main] Deteniendo servidor...")
