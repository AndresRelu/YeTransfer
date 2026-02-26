# YeTransfer — Guía de Desarrollo Paso a Paso

> **Objetivo:** Construir un sistema de sincronización de portapapeles multiplataforma (Windows ↔ Android) usando WebSockets, con modo LAN directo y modo relay en la nube.

---

## Índice

1. [Fase 0 — Preparación del Entorno](#fase-0--preparación-del-entorno)
2. [Fase 1 — Backend (Relay WebSocket)](#fase-1--backend-relay-websocket)
3. [Fase 2 — Cliente de Escritorio (Windows)](#fase-2--cliente-de-escritorio-windows)
4. [Fase 3 — Integración Escritorio ↔ Backend](#fase-3--integración-escritorio--backend)
5. [Fase 4 — Aplicación Móvil (Android)](#fase-4--aplicación-móvil-android)
6. [Fase 5 — Integración Completa (PC ↔ Móvil)](#fase-5--integración-completa-pc--móvil)
7. [Fase 6 — Descubrimiento LAN Automático](#fase-6--descubrimiento-lan-automático)
8. [Fase 7 — Modo Híbrido (LAN + Relay)](#fase-7--modo-híbrido-lan--relay)
9. [Fase 8 — Seguridad y Cifrado](#fase-8--seguridad-y-cifrado)
10. [Fase 9 — Pulido, UI y Empaquetado](#fase-9--pulido-ui-y-empaquetado)
11. [Apéndice A — Cómo Testear en Cada Fase](#apéndice-a--cómo-testear-en-cada-fase)
12. [Apéndice B — Arquitectura y Estructura de Carpetas](#apéndice-b--arquitectura-y-estructura-de-carpetas)
13. [Apéndice C — Protocolo de Mensajes](#apéndice-c--protocolo-de-mensajes)

---

## Arquitectura General

```

                    YeTransfer System

      WebSocket
   Desktop Backend/Relay
   (Win) (FastAPI + WS)
   Python + WebSocket
   React UI

                                 WebSocket
        LAN directo
        (cuando sea posible)

          Mobile App
                                  (React Native)
                                   Android


```

---

## Fase 0 — Preparación del Entorno

### Paso 0.1 — Instalar herramientas base

| Herramienta | Para qué | Dónde instalar |
|---|---|---|
| **Python 3.11+** | Backend + cliente desktop | PC |
| **Node.js 20 LTS** | React (desktop UI) + React Native (móvil) | PC |
| **Git** | Control de versiones | PC |
| **VS Code** | Editor de código | PC |
| **Android Studio** | Emulador + SDK de Android | PC |
| **Expo CLI** | Desarrollo React Native simplificado | PC (`npm install -g expo-cli`) |
| **Expo Go** (app) | Correr la app en tu celular real | Celular (Play Store) |

### Paso 0.2 — Crear estructura de proyecto

```bash
mkdir -p YeTransfer/{backend,desktop,mobile,shared,docs}
cd YeTransfer
git init
```

**Estructura objetivo:**

```
YeTransfer/
 backend/ # FastAPI + WebSocket relay
    app/
       main.py
       ws_manager.py
       models.py
       config.py
    tests/
    requirements.txt
    Dockerfile
 desktop/ # Cliente Windows
    src/
       clipboard_monitor.py
       ws_client.py
       lan_discovery.py
       main.py
    ui/ # React UI (Electron o Tauri)
       src/
       package.json
    requirements.txt
    tests/
 mobile/ # React Native (Expo)
    src/
    App.tsx
    package.json
 shared/ # Esquemas y constantes compartidas
    protocol.md
 docs/
 GUIA_DESARROLLO.md
 README.md
```

### Paso 0.3 — Configurar entornos virtuales

```bash
# Backend
cd backend
python -m venv venv
source venv/bin/activate # Linux/Mac
# venv\Scripts\activate # Windows
pip install fastapi uvicorn websockets pydantic
pip freeze > requirements.txt

# Desktop
cd ../desktop
python -m venv venv
source venv/bin/activate
pip install websockets pyperclip
pip freeze > requirements.txt
```

### Paso 0.4 — Configurar React Native (Expo)

```bash
cd ../mobile
npx create-expo-app@latest YeTransferMobile --template blank-typescript
cd YeTransferMobile
npx expo install expo-clipboard
```

---

### CHECKPOINT 0 — Entorno listo

Verifica lo siguiente antes de avanzar:

- [ ] `python --version` → 3.11+
- [ ] `node --version` → 20+
- [ ] `git status` → repositorio inicializado
- [ ] `cd backend && source venv/bin/activate && python -c "import fastapi; print('OK')"` → OK
- [ ] `cd mobile/YeTransferMobile && npx expo start` → Muestra QR y se abre en el navegador
- [ ] Android Studio instalado o Expo Go instalado en tu celular
- [ ] Estructura de carpetas creada

**Si algo falla aquí, NO avances. Resuelve primero.**

---

## Fase 1 — Backend (Relay WebSocket)

> **Meta:** Crear un servidor WebSocket que reciba mensajes de un cliente y los reenvíe a todos los demás clientes conectados.

### Paso 1.1 — Entender WebSockets (5 min de lectura)

Un WebSocket es una conexión persistente entre cliente y servidor. A diferencia de HTTP (petición → respuesta), un WebSocket permanece abierto y ambos lados pueden enviar mensajes en cualquier momento. Esto es ideal para sincronización en tiempo real.

### Paso 1.2 — Crear el Connection Manager

**Archivo:** `backend/app/ws_manager.py`

```python
from fastapi import WebSocket
from typing import Dict
import json
import logging

logger = logging.getLogger(__name__)

class ConnectionManager:
    """Gestiona todas las conexiones WebSocket activas."""

    def __init__(self):
        # device_id → WebSocket
        self.active_connections: Dict[str, WebSocket] = {}

    async def connect(self, device_id: str, websocket: WebSocket):
        await websocket.accept()
        self.active_connections[device_id] = websocket
        logger.info(f"Dispositivo conectado: {device_id} | Total: {len(self.active_connections)}")

    def disconnect(self, device_id: str):
        self.active_connections.pop(device_id, None)
        logger.info(f"Dispositivo desconectado: {device_id} | Total: {len(self.active_connections)}")

    async def broadcast(self, message: dict, sender_id: str):
        """Envía el mensaje a TODOS excepto al remitente."""
        disconnected = []
        for device_id, ws in self.active_connections.items():
            if device_id != sender_id:
                try:
                    await ws.send_json(message)
                except Exception:
                    disconnected.append(device_id)
        for d_id in disconnected:
            self.disconnect(d_id)
```

**Qué aprendes aquí:**
- Diccionarios en Python para mapear conexiones
- Patrón async/await para operaciones no bloqueantes
- Manejo de errores al enviar a conexiones muertas

### Paso 1.3 — Definir los modelos de mensajes

**Archivo:** `backend/app/models.py`

```python
from pydantic import BaseModel
from typing import Optional
from datetime import datetime

class ClipboardMessage(BaseModel):
    type: str = "clipboard_sync" # tipo de mensaje
    device_id: str # quién lo envía
    content: str # texto del portapapeles
    timestamp: Optional[str] = None # cuándo se copió

    def __init__(self, **data):
        super().__init__(**data)
        if not self.timestamp:
            self.timestamp = datetime.utcnow().isoformat()
```

### Paso 1.4 — Crear el servidor FastAPI

**Archivo:** `backend/app/main.py`

```python
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query
from .ws_manager import ConnectionManager
import json
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="YeTransfer Relay Server")
manager = ConnectionManager()

@app.get("/health")
async def health_check():
    """Endpoint para verificar que el servidor está vivo."""
    return {
        "status": "ok",
        "connections": len(manager.active_connections)
    }

@app.websocket("/ws/{device_id}")
async def websocket_endpoint(websocket: WebSocket, device_id: str):
    await manager.connect(device_id, websocket)
    try:
        while True:
            data = await websocket.receive_json()
            data["device_id"] = device_id # asegurar identidad
            logger.info(f"Mensaje de {device_id}: {data.get('content', '')[:50]}...")
            await manager.broadcast(data, sender_id=device_id)
    except WebSocketDisconnect:
        manager.disconnect(device_id)
        logger.info(f"Desconexión limpia de {device_id}")
    except Exception as e:
        manager.disconnect(device_id)
        logger.error(f"Error con {device_id}: {e}")
```

### Paso 1.5 — Crear archivo de configuración

**Archivo:** `backend/app/config.py`

```python
import os

# Configuración centralizada
HOST = os.getenv("YT_HOST", "0.0.0.0")
PORT = int(os.getenv("YT_PORT", "8765"))
```

### Paso 1.6 — Arrancar el servidor

```bash
cd backend
source venv/bin/activate
uvicorn app.main:app --host 0.0.0.0 --port 8765 --reload
```

**Deberías ver:**
```
INFO: Uvicorn running on http://0.0.0.0:8765
INFO: Started reloader process
```

### Paso 1.7 — Testear el backend SOLO (sin apps)

#### Método 1: Desde el navegador
Abre `http://localhost:8765/health` → Deberías ver `{"status": "ok", "connections": 0}`

#### Método 2: Con un script de prueba Python

**Archivo:** `backend/tests/test_ws_manual.py`

```python
"""
Test manual: abre 2 terminales y corre este script en cada una con distinto ID.
    Terminal 1: python test_ws_manual.py cliente_A
    Terminal 2: python test_ws_manual.py cliente_B
Escribe un mensaje en Terminal 1 y verás que aparece en Terminal 2 y viceversa.
"""
import asyncio
import websockets
import json
import sys

DEVICE_ID = sys.argv[1] if len(sys.argv) > 1 else "test_device"
URI = f"ws://localhost:8765/ws/{DEVICE_ID}"

async def listen(ws):
    async for message in ws:
        data = json.loads(message)
        print(f"\n Recibido de {data.get('device_id', '?')}: {data.get('content', '')}")
        print("Escribe algo > ", end="", flush=True)

async def send(ws):
    loop = asyncio.get_event_loop()
    while True:
        text = await loop.run_in_executor(None, lambda: input("Escribe algo > "))
        msg = {"type": "clipboard_sync", "content": text, "device_id": DEVICE_ID}
        await ws.send(json.dumps(msg))

async def main():
    async with websockets.connect(URI) as ws:
        print(f" Conectado como '{DEVICE_ID}' a {URI}")
        await asyncio.gather(listen(ws), send(ws))

if __name__ == "__main__":
    asyncio.run(main())
```

**Cómo testear:**
1. Abre **Terminal 1**: `python tests/test_ws_manual.py PC`
2. Abre **Terminal 2**: `python tests/test_ws_manual.py PHONE`
3. Escribe "hola" en Terminal 1 → debe aparecer en Terminal 2
4. Escribe "mundo" en Terminal 2 → debe aparecer en Terminal 1

#### Método 3: Tests automatizados

**Archivo:** `backend/tests/test_backend.py`

```python
import pytest
from fastapi.testclient import TestClient
from app.main import app

def test_health():
    client = TestClient(app)
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"

def test_websocket_connection():
    client = TestClient(app)
    with client.websocket_connect("/ws/test_device_1") as ws:
        ws.send_json({"type": "clipboard_sync", "content": "hello", "device_id": "test_device_1"})
        # No habrá respuesta porque no hay otro cliente, pero no debe crashear

def test_websocket_broadcast():
    client = TestClient(app)
    with client.websocket_connect("/ws/device_A") as ws_a:
        with client.websocket_connect("/ws/device_B") as ws_b:
            ws_a.send_json({"type": "clipboard_sync", "content": "hola mundo", "device_id": "device_A"})
            data = ws_b.receive_json()
            assert data["content"] == "hola mundo"
            assert data["device_id"] == "device_A"
```

```bash
pip install pytest httpx
pytest tests/ -v
```

---

### CHECKPOINT 1 — Backend funcional

- [ ] `GET /health` responde `{"status": "ok"}`
- [ ] El test manual con 2 terminales muestra mensajes cruzados
- [ ] `pytest tests/ -v` → todos los tests pasan
- [ ] Entiendes qué es un WebSocket y cómo funciona el broadcast

---

## Fase 2 — Cliente de Escritorio (Windows)

> **Meta:** Crear un programa en Python que detecte cuando copias texto y lo envíe por WebSocket.

### Paso 2.1 — Monitor de portapapeles

**Archivo:** `desktop/src/clipboard_monitor.py`

```python
import pyperclip
import time
import asyncio
from typing import Callable, Optional

class ClipboardMonitor:
    """Detecta cambios en el portapapeles del sistema."""

    def __init__(self, on_change: Callable[[str], None], poll_interval: float = 0.5):
        self.on_change = on_change
        self.poll_interval = poll_interval
        self._last_content: Optional[str] = None
        self._running = False
        self._ignore_next = False # Para ignorar cambios que nosotros mismos hacemos

    def start(self):
        self._running = True
        self._last_content = pyperclip.paste()
        print(f" Monitor de portapapeles iniciado (polling cada {self.poll_interval}s)")

    def stop(self):
        self._running = False

    def ignore_next_change(self):
        """Marcar que el siguiente cambio es nuestro (recibido de otro dispositivo)."""
        self._ignore_next = True

    def set_clipboard(self, text: str):
        """Pone texto en el portapapeles sin disparar el listener."""
        self.ignore_next_change()
        self._last_content = text
        pyperclip.copy(text)
        print(f" Portapapeles actualizado con contenido remoto")

    async def poll(self):
        """Loop principal que detecta cambios."""
        while self._running:
            try:
                current = pyperclip.paste()
                if current != self._last_content and current.strip():
                    if self._ignore_next:
                        self._ignore_next = False
                    else:
                        self._last_content = current
                        self.on_change(current)
            except Exception as e:
                print(f"Error leyendo portapapeles: {e}")
            await asyncio.sleep(self.poll_interval)
```

### Paso 2.2 — Cliente WebSocket

**Archivo:** `desktop/src/ws_client.py`

```python
import asyncio
import websockets
import json
from typing import Callable, Optional
import logging

logger = logging.getLogger(__name__)

class WSClient:
    """Cliente WebSocket para conectarse al relay o directamente por LAN."""

    def __init__(self, device_id: str, on_message: Callable[[dict], None]):
        self.device_id = device_id
        self.on_message = on_message
        self.ws: Optional[websockets.WebSocketClientProtocol] = None
        self._uri: Optional[str] = None
        self._running = False
        self._reconnect_delay = 2 # segundos

    async def connect(self, uri: str):
        self._uri = uri
        self._running = True
        while self._running:
            try:
                async with websockets.connect(uri) as ws:
                    self.ws = ws
                    logger.info(f" Conectado a {uri}")
                    print(f" Conectado al servidor: {uri}")
                    async for message in ws:
                        try:
                            data = json.loads(message)
                            self.on_message(data)
                        except json.JSONDecodeError:
                            logger.warning(f"Mensaje no JSON recibido: {message}")
            except (websockets.exceptions.ConnectionClosed, OSError) as e:
                logger.warning(f"Conexión perdida: {e}. Reintentando en {self._reconnect_delay}s...")
                print(f" Conexión perdida. Reintentando en {self._reconnect_delay}s...")
                await asyncio.sleep(self._reconnect_delay)

    async def send(self, content: str):
        if self.ws:
            message = {
                "type": "clipboard_sync",
                "device_id": self.device_id,
                "content": content
            }
            try:
                await self.ws.send(json.dumps(message))
                logger.info(f" Enviado: {content[:50]}...")
            except Exception as e:
                logger.error(f"Error enviando: {e}")

    def stop(self):
        self._running = False
```

### Paso 2.3 — Programa principal del escritorio

**Archivo:** `desktop/src/main.py`

```python
import asyncio
import uuid
import platform
from clipboard_monitor import ClipboardMonitor
from ws_client import WSClient

# Configuración
SERVER_HOST = "localhost"
SERVER_PORT = 8765
DEVICE_ID = f"desktop_{platform.node()}_{uuid.uuid4().hex[:6]}"

# Cola para mensajes salientes
outgoing_queue: asyncio.Queue = asyncio.Queue()

def on_clipboard_change(text: str):
    """Callback cuando el portapapeles local cambia."""
    print(f" Texto copiado localmente: {text[:80]}...")
    outgoing_queue.put_nowait(text)

def on_remote_message(data: dict):
    """Callback cuando llega un mensaje de otro dispositivo."""
    content = data.get("content", "")
    sender = data.get("device_id", "desconocido")
    print(f" Recibido de {sender}: {content[:80]}...")
    clipboard_monitor.set_clipboard(content)

# Inicializar componentes
clipboard_monitor = ClipboardMonitor(on_change=on_clipboard_change)
ws_client = WSClient(device_id=DEVICE_ID, on_message=on_remote_message)

async def send_loop():
    """Procesa la cola de mensajes salientes."""
    while True:
        text = await outgoing_queue.get()
        await ws_client.send(text)

async def main():
    uri = f"ws://{SERVER_HOST}:{SERVER_PORT}/ws/{DEVICE_ID}"
    print(f" YeTransfer Desktop — ID: {DEVICE_ID}")
    print(f" Conectando a {uri}...")

    clipboard_monitor.start()

    await asyncio.gather(
        ws_client.connect(uri),
        clipboard_monitor.poll(),
        send_loop()
    )

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n YeTransfer Desktop detenido")
```

### Paso 2.4 — Testear escritorio SOLO

**Sin necesidad de celular ni otro dispositivo:**

1. **Terminal 1** — Arranca el backend:
   ```bash
   cd backend && uvicorn app.main:app --host 0.0.0.0 --port 8765
   ```

2. **Terminal 2** — Arranca el cliente desktop:
   ```bash
   cd desktop && python src/main.py
   ```

3. **Terminal 3** — Arranca el script de prueba simulando un "celular":
   ```bash
   cd backend && python tests/test_ws_manual.py fake_phone
   ```

4. **Prueba:**
   - Copia un texto con Ctrl+C en tu PC → debe aparecer en Terminal 3
   - Escribe un texto en Terminal 3 → debe actualizarse tu portapapeles (verifica con Ctrl+V)

---

### CHECKPOINT 2 — Cliente desktop funcional

- [ ] Al copiar texto, se envía al backend
- [ ] Al recibir texto del backend, se pone en el portapapeles
- [ ] La reconexión automática funciona (apaga y prende el backend)
- [ ] No se genera un loop infinito (copiar→enviar→recibir→copiar→...)

---

## Fase 3 — Integración Escritorio ↔ Backend

> **Meta:** Asegurar que la comunicación es robusta y manejar edge cases.

### Paso 3.1 — Evitar loops de eco

El problema más común: copias texto → se envía al server → el server te lo reenvía → lo pones en el portapapeles → detectas un cambio → lo envías de nuevo → loop infinito.

**Solución (ya implementada):** El `ignore_next_change()` en `ClipboardMonitor` y el filtro en el backend que no reenvía al remitente.

### Paso 3.2 — Añadir deduplicación por hash

**Archivo:** `desktop/src/ws_client.py` — agregar:

```python
import hashlib

def _hash(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()[:16]
```

Antes de enviar, verifica que el hash del contenido sea diferente al último enviado. Esto evita envíos duplicados.

### Paso 3.3 — Test de estrés

Crea un script que copie texto rápidamente al portapapeles (simulando uso real):

```python
# desktop/tests/test_rapid_copy.py
import pyperclip
import time

textos = [f"Texto de prueba número {i}" for i in range(20)]
for t in textos:
    pyperclip.copy(t)
    time.sleep(0.3) # Más rápido que el polling
```

Observa que no se pierdan mensajes ni se generen loops.

---

### CHECKPOINT 3 — Integración robusta

- [ ] No hay loops de eco
- [ ] Texto duplicado no se reenvía
- [ ] Copia rápida no causa crash
- [ ] Desconexión y reconexión funcionan suavemente

---

## Fase 4 — Aplicación Móvil (Android)

> **Meta:** Crear la app React Native que se conecte al WebSocket y sincronice el portapapeles.

### Paso 4.1 — Entender las limitaciones de Android

**IMPORTANTE:** Android no permite leer el portapapeles en segundo plano (desde Android 10+). La app SOLO puede leer el portapapeles cuando está en primer plano y el usuario interactúa con ella.

**Flujo real en móvil:**
- **Recibir:** El WebSocket recibe texto del PC → se muestra en la app → el usuario toca "Copiar" → queda en el portapapeles del celular
- **Enviar:** El usuario copia texto en el celular → abre la app → toca "Enviar" → se envía por WebSocket

### Paso 4.2 — Setup del proyecto React Native

```bash
cd mobile/YeTransferMobile
npx expo install expo-clipboard
npm install # si aún no lo hiciste
```

### Paso 4.3 — Pantalla principal

**Archivo:** `mobile/YeTransferMobile/App.tsx`

```tsx
import React, { useState, useEffect, useRef, useCallback } from 'react';
import {
  StyleSheet, Text, View, TouchableOpacity,
  TextInput, FlatList, SafeAreaView, Alert, AppState
} from 'react-native';
import * as Clipboard from 'expo-clipboard';

const SERVER_URL = 'ws://TU_IP_LOCAL:8765/ws/'; // <-- Cambia esto
const DEVICE_ID = `android_${Date.now().toString(36)}`;

interface ClipboardEntry {
  id: string;
  content: string;
  from: string;
  timestamp: Date;
}

export default function App() {
  const [connected, setConnected] = useState(false);
  const [history, setHistory] = useState<ClipboardEntry[]>([]);
  const [serverIp, setServerIp] = useState('192.168.1.XXX'); // Tu IP local
  const ws = useRef<WebSocket | null>(null);

  const connectToServer = useCallback(() => {
    const url = `ws://${serverIp}:8765/ws/${DEVICE_ID}`;
    console.log(`Conectando a ${url}...`);

    const socket = new WebSocket(url);

    socket.onopen = () => {
      console.log('Conectado!');
      setConnected(true);
    };

    socket.onmessage = (event) => {
      try {
        const data = JSON.parse(event.data);
        if (data.type === 'clipboard_sync' && data.content) {
          const entry: ClipboardEntry = {
            id: Date.now().toString(),
            content: data.content,
            from: data.device_id || 'PC',
            timestamp: new Date(),
          };
          setHistory(prev => [entry, ...prev]);
        }
      } catch (e) {
        console.error('Error parseando mensaje:', e);
      }
    };

    socket.onclose = () => {
      console.log('Desconectado');
      setConnected(false);
      // Reintentar en 3 segundos
      setTimeout(connectToServer, 3000);
    };

    socket.onerror = (error) => {
      console.error('Error WebSocket:', error);
    };

    ws.current = socket;
  }, [serverIp]);

  useEffect(() => {
    return () => {
      ws.current?.close();
    };
  }, []);

  const sendClipboard = async () => {
    const text = await Clipboard.getStringAsync();
    if (text && ws.current?.readyState === WebSocket.OPEN) {
      const msg = {
        type: 'clipboard_sync',
        device_id: DEVICE_ID,
        content: text,
      };
      ws.current.send(JSON.stringify(msg));
      Alert.alert('Enviado', `"${text.substring(0, 50)}..." enviado al PC`);
    } else {
      Alert.alert('Error', 'No hay texto en el portapapeles o no estás conectado');
    }
  };

  const copyToClipboard = async (text: string) => {
    await Clipboard.setStringAsync(text);
    Alert.alert('Copiado', 'Texto copiado al portapapeles del celular');
  };

  return (
    <SafeAreaView style={styles.container}>
      <Text style={styles.title}>YeTransfer</Text>

      {/* Indicador de conexión */}
      <View style={styles.statusRow}>
        <View style={[styles.statusDot, { backgroundColor: connected ? '#4CAF50' : '#f44336' }]} />
        <Text style={styles.statusText}>{connected ? 'Conectado' : 'Desconectado'}</Text>
      </View>

      {/* IP del servidor */}
      <View style={styles.ipRow}>
        <TextInput
          style={styles.ipInput}
          value={serverIp}
          onChangeText={setServerIp}
          placeholder="IP del servidor"
          keyboardType="numeric"
        />
        <TouchableOpacity style={styles.connectBtn} onPress={connectToServer}>
          <Text style={styles.btnText}>Conectar</Text>
        </TouchableOpacity>
      </View>

      {/* Botón enviar portapapeles */}
      <TouchableOpacity style={styles.sendBtn} onPress={sendClipboard}>
        <Text style={styles.sendBtnText}> Enviar Portapapeles al PC</Text>
      </TouchableOpacity>

      {/* Historial */}
      <Text style={styles.sectionTitle}>Historial recibido:</Text>
      <FlatList
        data={history}
        keyExtractor={(item) => item.id}
        renderItem={({ item }) => (
          <TouchableOpacity style={styles.historyItem} onPress={() => copyToClipboard(item.content)}>
            <Text style={styles.historyFrom}>De: {item.from}</Text>
            <Text style={styles.historyContent} numberOfLines={2}>{item.content}</Text>
            <Text style={styles.historyHint}>Toca para copiar</Text>
          </TouchableOpacity>
        )}
        ListEmptyComponent={<Text style={styles.emptyText}>Aún no se ha recibido nada</Text>}
      />
    </SafeAreaView>
  );
}

const styles = StyleSheet.create({
  container: { flex: 1, padding: 20, backgroundColor: '#1a1a2e' },
  title: { fontSize: 28, fontWeight: 'bold', color: '#e94560', textAlign: 'center', marginTop: 10 },
  statusRow: { flexDirection: 'row', alignItems: 'center', justifyContent: 'center', marginVertical: 10 },
  statusDot: { width: 12, height: 12, borderRadius: 6, marginRight: 8 },
  statusText: { color: '#fff', fontSize: 16 },
  ipRow: { flexDirection: 'row', marginVertical: 10 },
  ipInput: { flex: 1, backgroundColor: '#16213e', color: '#fff', padding: 12, borderRadius: 8, fontSize: 16 },
  connectBtn: { backgroundColor: '#e94560', padding: 12, borderRadius: 8, marginLeft: 10, justifyContent: 'center' },
  btnText: { color: '#fff', fontWeight: 'bold' },
  sendBtn: { backgroundColor: '#0f3460', padding: 16, borderRadius: 12, marginVertical: 15, alignItems: 'center' },
  sendBtnText: { color: '#fff', fontSize: 18, fontWeight: 'bold' },
  sectionTitle: { color: '#e94560', fontSize: 18, fontWeight: 'bold', marginBottom: 10 },
  historyItem: { backgroundColor: '#16213e', padding: 12, borderRadius: 8, marginBottom: 8 },
  historyFrom: { color: '#e94560', fontSize: 12, marginBottom: 4 },
  historyContent: { color: '#fff', fontSize: 16 },
  historyHint: { color: '#666', fontSize: 11, marginTop: 4 },
  emptyText: { color: '#666', textAlign: 'center', marginTop: 20 },
});
```

### Paso 4.4 — Cómo testear la app móvil

#### Opción A: Celular real + Expo Go (RECOMENDADA)

```
 Tu celular y tu PC deben estar en la MISMA red WiFi
```

1. **Averigua la IP local de tu PC:**
   ```bash
   # Linux/Mac
   ip addr show | grep "inet " | grep -v 127.0.0.1
   # Windows
   ipconfig | findstr "IPv4"
   ```
   Ejemplo: `192.168.1.42`

2. **Configura la app:** Cambia `SERVER_URL` y `serverIp` para que usen esa IP

3. **Arranca el backend en tu PC:**
   ```bash
   cd backend
   uvicorn app.main:app --host 0.0.0.0 --port 8765
   ```
   > `0.0.0.0` es crucial: significa "escuchar en todas las interfaces de red", no solo localhost.

4. **Arranca Expo:**
   ```bash
   cd mobile/YeTransferMobile
   npx expo start
   ```
   Aparecerá un código QR.

5. **En tu celular:**
   - Abre la app **Expo Go**
   - Escanea el QR
   - La app YeTransfer se cargará en tu celular

6. **Prueba el flujo:**
   - **PC → Celular:** Copia texto en tu PC con Ctrl+C → aparece en la lista de la app del celular → toca para copiar
   - **Celular → PC:** Copia texto en el celular → abre la app → toca "Enviar Portapapeles" → aparece en tu portapapeles del PC

#### Opción B: Emulador Android (si no tienes celular a mano)

1. Abre Android Studio → AVD Manager → Crea un dispositivo virtual
2. Arranca el emulador
3. En la terminal de Expo: presiona `a` para abrir en el emulador Android
4. **Importante:** El emulador usa `10.0.2.2` para referirse al `localhost` de tu PC:
   ```
   IP del servidor en el emulador: 10.0.2.2
   ```

#### Diagrama de testeo en esta fase:

```

                   TU RED WIFI

   PC (192.168.1.42)
   Backend corriendo en :8765
   Desktop client corriendo
   Expo dev server corriendo

   Celular (192.168.1.XX)
   Expo Go → carga tu app
       WebSocket → ws://192.168.1.42:8765


```

---

### CHECKPOINT 4 — App móvil funcional

- [ ] La app abre en Expo Go sin errores
- [ ] Se conecta al WebSocket (indicador verde)
- [ ] Recibe texto enviado desde el PC
- [ ] Puede enviar texto del portapapeles al PC
- [ ] El botón "Copiar" funciona correctamente

---

## Fase 5 — Integración Completa (PC ↔ Móvil)

> **Meta:** Probar el flujo completo de sincronización PC ↔ Android con todos los componentes corriendo.

### Paso 5.1 — Test de flujo completo

**Levanta todo (3 terminales):**

| Terminal | Comando | Qué hace |
|---|---|---|
| 1 | `cd backend && uvicorn app.main:app --host 0.0.0.0 --port 8765` | Servidor relay |
| 2 | `cd desktop && python src/main.py` | Cliente escritorio |
| 3 | `cd mobile/YeTransferMobile && npx expo start` | Dev server para el celular |

**Pruebas a realizar:**

| # | Acción | Resultado esperado |
|---|---|---|
| 1 | Copia "hola mundo" en el PC | Aparece en la app del celular |
| 2 | Toca el mensaje en la app | Se copia al portapapeles del celular |
| 3 | Pega en WhatsApp u otra app | Aparece "hola mundo" |
| 4 | Copia un texto en el celular | — (no pasa nada aún) |
| 5 | Abre la app y toca "Enviar" | El texto aparece en el portapapeles del PC |
| 6 | Haz Ctrl+V en el PC | Aparece el texto del celular |

### Paso 5.2 — Manejar múltiples dispositivos

El backend ya soporta múltiples conexiones. Prueba con:
- 2 PCs (o 2 instancias del cliente desktop con distintos IDs)
- 1 PC + 1 Celular + 1 emulador

---

### CHECKPOINT 5 — Sistema completo funcionando

- [ ] PC copia → llega al celular
- [ ] Celular envía → llega al PC
- [ ] Múltiples dispositivos reciben el broadcast
- [ ] No hay loops ni duplicados
- [ ] La reconexión automática funciona al desconectar y reconectar

---

## Fase 6 — Descubrimiento LAN Automático

> **Meta:** Que los dispositivos se encuentren automáticamente en la misma red sin configurar IPs.

### Paso 6.1 — Entender mDNS / UDP Broadcast

Dos opciones para descubrimiento en red local:

| Método | Cómo funciona | Pros | Contras |
|---|---|---|---|
| **UDP Broadcast** | Envía un paquete a toda la red y espera respuesta | Simple, funciona en todas partes | No pasa firewalls/routers |
| **mDNS (Zeroconf)** | Protocolo estándar de descubrimiento (como Bonjour) | Más robusto y estándar | Más complejo, puede no funcionar en Android |

**Recomendación:** Empezar con UDP Broadcast por simplicidad.

### Paso 6.2 — Implementar descubrimiento UDP

**Archivo:** `desktop/src/lan_discovery.py`

```python
import socket
import asyncio
import json
import logging

logger = logging.getLogger(__name__)

DISCOVERY_PORT = 8766
MAGIC = "YETRANSFER_DISCOVERY"

class LANDiscovery:
    """Descubre otros dispositivos YeTransfer en la red local."""

    def __init__(self, device_id: str, ws_port: int = 8765):
        self.device_id = device_id
        self.ws_port = ws_port

    async def broadcast_presence(self, interval: float = 5.0):
        """Anuncia periódicamente nuestra presencia en la red."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        sock.setblocking(False)

        message = json.dumps({
            "magic": MAGIC,
            "device_id": self.device_id,
            "ws_port": self.ws_port,
            "type": "announcement"
        }).encode()

        while True:
            try:
                sock.sendto(message, ('<broadcast>', DISCOVERY_PORT))
                logger.debug(f"Broadcast enviado")
            except Exception as e:
                logger.error(f"Error en broadcast: {e}")
            await asyncio.sleep(interval)

    async def listen_for_peers(self, on_peer_found):
        """Escucha anuncios de otros dispositivos."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(('', DISCOVERY_PORT))
        sock.setblocking(False)

        loop = asyncio.get_event_loop()
        while True:
            try:
                data, addr = await loop.sock_recvfrom(sock, 1024)
                message = json.loads(data.decode())
                if message.get("magic") == MAGIC and message.get("device_id") != self.device_id:
                    peer_info = {
                        "device_id": message["device_id"],
                        "ip": addr[0],
                        "ws_port": message.get("ws_port", 8765)
                    }
                    on_peer_found(peer_info)
            except Exception as e:
                logger.error(f"Error escuchando peers: {e}")
                await asyncio.sleep(1)
```

### Paso 6.3 — Testear descubrimiento LAN

**Sin celular:** Corre dos instancias del script de descubrimiento en la misma PC (simulan dos dispositivos):

```python
# desktop/tests/test_lan_discovery.py
import asyncio
from src.lan_discovery import LANDiscovery

def on_found(peer):
    print(f" Peer encontrado: {peer}")

async def main():
    discovery = LANDiscovery(device_id="test_pc")
    await asyncio.gather(
        discovery.broadcast_presence(interval=3),
        discovery.listen_for_peers(on_found)
    )

asyncio.run(main())
```

---

### CHECKPOINT 6 — Descubrimiento LAN

- [ ] Dispositivos se detectan automáticamente en la misma red
- [ ] Se obtiene la IP del peer correctamente
- [ ] El broadcast no interfiere con el tráfico de red normal

---

## Fase 7 — Modo Híbrido (LAN + Relay)

> **Meta:** Selección automática entre conexión LAN directa y relay por nube.

### Paso 7.1 — Lógica de selección de modo

```python
# desktop/src/connection_strategy.py

class ConnectionStrategy:
    """Decide automáticamente si usar LAN directo o relay."""

    def __init__(self):
        self.lan_peers = {} # device_id → {ip, port, last_seen}
        self.relay_url = None # URL del servidor relay
        self.mode = "relay" # "lan" o "relay"

    async def decide_mode(self):
        """
        Prioridad:
        1. Si hay peers LAN disponibles y alcanzables → modo LAN
        2. Si no → modo relay (nube)
        """
        if self.lan_peers:
            # Verificar que al menos un peer LAN responda
            for peer_id, info in self.lan_peers.items():
                if await self._ping_peer(info['ip'], info['ws_port']):
                    self.mode = "lan"
                    return "lan", info
            # Ningún peer LAN alcanzable
            self.mode = "relay"
            return "relay", None
        self.mode = "relay"
        return "relay", None

    async def _ping_peer(self, ip: str, port: int, timeout: float = 2.0) -> bool:
        """Intenta conectarse brevemente para verificar que el peer existe."""
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(ip, port), timeout=timeout
            )
            writer.close()
            await writer.wait_closed()
            return True
        except:
            return False
```

### Paso 7.2 — Integrar en el flujo principal

El `main.py` del desktop ahora:
1. Arranca el descubrimiento LAN
2. Si encuentra peers → conexión directa WebSocket
3. Si no → conecta al relay
4. Monitorea cambios de red y cambia de modo automáticamente

---

### CHECKPOINT 7 — Modo híbrido

- [ ] En la misma red WiFi → se conecta directo por LAN
- [ ] Fuera de la misma red → usa el relay
- [ ] Si el peer LAN desaparece → cambia automáticamente a relay
- [ ] Si un peer LAN aparece → cambia automáticamente a LAN

---

## Fase 8 — Seguridad y Cifrado

> **Meta:** Proteger el contenido del portapapeles en tránsito.

### Paso 8.1 — Autenticación por token

```python
# shared/auth.py
import secrets
import hashlib

def generate_pairing_code() -> str:
    """Genera un código de 6 dígitos para emparejar dispositivos."""
    return secrets.token_hex(3).upper() # ej: "A3F2B1"

def derive_key(pairing_code: str, salt: str = "YeTransfer_v1") -> bytes:
    """Deriva una clave de cifrado del código de emparejamiento."""
    return hashlib.pbkdf2_hmac('sha256', pairing_code.encode(), salt.encode(), 100000)
```

**Flujo de emparejamiento:**
1. PC genera un código de 6 caracteres y lo muestra en pantalla
2. El usuario escribe el código en la app del celular
3. Ambos derivan la misma clave de cifrado
4. Todos los mensajes se cifran con esa clave

### Paso 8.2 — Cifrado de mensajes

```python
# shared/crypto.py
from cryptography.fernet import Fernet
import base64

class MessageCrypto:
    def __init__(self, key: bytes):
        # Fernet necesita una clave de 32 bytes codificada en base64
        self.fernet = Fernet(base64.urlsafe_b64encode(key[:32]))

    def encrypt(self, plaintext: str) -> str:
        return self.fernet.encrypt(plaintext.encode()).decode()

    def decrypt(self, ciphertext: str) -> str:
        return self.fernet.decrypt(ciphertext.encode()).decode()
```

### Paso 8.3 — WSS (WebSocket Secure)

Para producción, usar HTTPS/WSS:
```bash
# Generar certificados para desarrollo
openssl req -x509 -newkey rsa:4096 -keyout key.pem -out cert.pem -days 365 -nodes
```

```python
# En el backend
uvicorn app.main:app --host 0.0.0.0 --port 8765 --ssl-keyfile key.pem --ssl-certfile cert.pem
```

---

### CHECKPOINT 8 — Seguridad básica

- [ ] Los dispositivos se emparejan con un código
- [ ] Los mensajes viajan cifrados
- [ ] No es posible leer el contenido interceptando el tráfico
- [ ] WSS funciona en modo relay

---

## Fase 9 — Pulido, UI y Empaquetado

> **Meta:** Hacer que todo sea usable y empaquetable.

### Paso 9.1 — Interfaz de escritorio (Electron + React)

```bash
cd desktop/ui
npx create-react-app yeTransfer-ui --template typescript
cd yeTransfer-ui
npm install electron electron-builder --save-dev
```

La UI mostrará:
- Estado de conexión (verde/rojo)
- Último texto sincronizado
- Historial
- Configuración (modo LAN/relay, código de emparejamiento)
- Icono en la bandeja del sistema (system tray)

### Paso 9.2 — Empaquetar escritorio

```bash
# Con electron-builder
npm run build
npx electron-builder --win
```

### Paso 9.3 — Compilar app Android

```bash
cd mobile/YeTransferMobile
npx expo build:android
# O con EAS Build:
npx eas build --platform android
```

### Paso 9.4 — Empaquetar backend (Docker)

**Archivo:** `backend/Dockerfile`
```dockerfile
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app/ ./app/
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8765"]
```

```bash
docker build -t yetransfer-relay .
docker run -p 8765:8765 yetransfer-relay
```

---

### CHECKPOINT 9 — Todo empaquetado

- [ ] La app de escritorio se instala como `.exe`
- [ ] La app Android se instala como `.apk`
- [ ] El backend corre en Docker
- [ ] Todo funciona sin ambiente de desarrollo

---

## Apéndice A — Cómo Testear en Cada Fase

Esta es la sección clave que resuelve la duda de **"¿cómo voy testeando si involucra PC y celular?"**

### Principio: Testea cada capa AISLADA antes de integrar

```
Capa 1: Backend solo → Tests automatizados + scripts manuales
Capa 2: Desktop solo → Conecta al backend con un "fake phone" (script)
Capa 3: Mobile solo → Conecta al backend con un "fake PC" (script)
Capa 4: Integración → Todo junto (PC real + celular real)
```

### Herramientas de testing por fase

| Fase | Qué testas | Herramienta | ¿Necesitas celular? |
|---|---|---|---|
| **1** | Backend relay | `pytest` + script manual en 2 terminales | No |
| **2** | Desktop clipboard | Desktop + script simulador | No |
| **3** | Integración PC-backend | Desktop + backend | No |
| **4** | App móvil UI | Expo Go en celular O emulador Android | Sí (o emulador) |
| **5** | Flujo completo | Backend + Desktop + Celular | Sí |
| **6** | Descubrimiento LAN | 2 scripts en la misma PC | No |
| **7** | Modo híbrido | PC + celular en misma/distinta red | Sí |
| **8** | Seguridad | Tests unitarios + Wireshark | No (opcional celular) |

### Setup de red para testeo PC ↔ Celular

```
REQUISITOS:
1. PC y celular en la MISMA red WiFi
2. El firewall del PC permite conexiones al puerto 8765
3. Conoces la IP local de tu PC (ej: 192.168.1.42)

VERIFICAR CONEXIÓN:
- En el celular, abre el navegador
- Navega a: http://192.168.1.42:8765/health
- Si ves {"status":"ok"} → hay conectividad
- Si no carga → revisa firewall o que estén en la misma red
```

### Resolver problemas comunes de red

| Problema | Causa probable | Solución |
|---|---|---|
| Celular no conecta al server | Firewall bloquea el puerto | `sudo ufw allow 8765` (Linux) o deshabilitar firewall temporal |
| Expo no carga en el celular | Celular en otra red | Verificar que ambos estén en la misma WiFi |
| `Connection refused` | Backend no escucha en 0.0.0.0 | Asegurar `--host 0.0.0.0` en uvicorn |
| WebSocket se cierra inmediatamente | IP incorrecta en la app | Verificar la IP con `ip addr` / `ipconfig` |
| Funciona en emulador pero no en celular | Emulador usa `10.0.2.2`, celular usa IP real | Cambiar la IP según el dispositivo |

---

## Apéndice B — Arquitectura y Estructura de Carpetas

### Arquitectura final completa

```

                      Backend Relay
                      FastAPI + WS
                      Puerto: 8765

                      /health (GET)
                      /ws/{id} (WS)





         Desktop Mobile Desktop
         Win #1 Android Win #2

         Monitor Manual Monitor
         clipboard send/ clipboard
         auto receive auto

               \ | /
                \ | /
                 \ | /

                 LAN Discovery (UDP)
                 Si están en misma red
                 → conexión directa

```

### Estructura de carpetas final

```
YeTransfer/
 backend/
    app/
       __init__.py
       main.py # FastAPI app + rutas
       ws_manager.py # Gestión de conexiones WS
       models.py # Schemas Pydantic
       config.py # Variables de configuración
    tests/
       test_backend.py # Tests automatizados
       test_ws_manual.py # Test manual interactivo
    requirements.txt
    Dockerfile
    venv/

 desktop/
    src/
       main.py # Punto de entrada
       clipboard_monitor.py # Detecta cambios en clipboard
       ws_client.py # Cliente WebSocket
       lan_discovery.py # Descubrimiento en red local
       connection_strategy.py # Decide LAN vs relay
    ui/ # Interfaz React/Electron
       src/
       public/
       package.json
    tests/
    requirements.txt
    venv/

 mobile/
    YeTransferMobile/ # Proyecto Expo/React Native
        App.tsx
        src/
           screens/
           services/
              websocket.ts
           utils/
        app.json
        package.json

 shared/ # Código/esquemas compartidos
    protocol.md
    auth.py
    crypto.py

 docs/
    architecture.md

 inicio.txt
 GUIA_DESARROLLO.md
 README.md
 .gitignore
```

---

## Apéndice C — Protocolo de Mensajes

### Formato JSON estándar

Todos los mensajes entre dispositivos siguen este formato:

```json
{
  "type": "clipboard_sync",
  "device_id": "desktop_PCNAME_a1b2c3",
  "content": "texto copiado aquí",
  "timestamp": "2026-02-26T15:30:00.000Z",
  "encrypted": false
}
```

### Tipos de mensaje planificados

| Tipo | Dirección | Descripción |
|---|---|---|
| `clipboard_sync` | Cliente → Server → Clientes | Sincronizar texto |
| `device_hello` | Cliente → Server | Registro inicial |
| `device_list` | Server → Cliente | Lista de dispositivos conectados |
| `ping` / `pong` | Bidireccional | Mantener conexión viva |
| `pair_request` | Cliente → Cliente | Solicitar emparejamiento |
| `pair_accept` | Cliente → Cliente | Aceptar emparejamiento |

---

## Resumen de Checkpoints

| # | Checkpoint | Qué valida |
|---|---|---|
| **0** | Entorno listo | Herramientas instaladas y estructura creada |
| **1** | Backend funcional | WebSocket relay funciona con tests |
| **2** | Desktop funcional | Monitor de clipboard + envío/recepción |
| **3** | Integración robusta | Sin loops, con deduplicación |
| **4** | Móvil funcional | App Android conecta y sincroniza |
| **5** | Sistema completo | PC ↔ Celular funciona end-to-end |
| **6** | Descubrimiento LAN | Dispositivos se encuentran solos |
| **7** | Modo híbrido | Cambio automático LAN ↔ relay |
| **8** | Seguridad | Cifrado y emparejamiento |
| **9** | Empaquetado | .exe + .apk + Docker listos |

---

> **Nota final:** Cada fase es independiente y testeable. No avances a la siguiente fase hasta que el checkpoint correspondiente esté 100% completado. Si algo no funciona, el error está en esa fase, no en las anteriores.
