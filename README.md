# Listas

API de listas compartidas (FastAPI) para la app Android de notas/listas de Nono y Laura.
Corre en el LXC 137 de Proxmox, en `/opt/listas`, puerto 8000.

## Instalar desde cero
```bash
apt install -y python3-venv git
git clone git@github.com:agmontoro/listas.git /opt/listas
cd /opt/listas
python3 -m venv venv && venv/bin/pip install -r requirements.txt
cp .env.example .env && nano .env      # rellenar los valores
useradd -r -s /usr/sbin/nologin listas && chown -R listas:listas /opt/listas
cp deploy/listas.service /etc/systemd/system/ && systemctl daemon-reload && systemctl enable --now listas
```

## Notas
- Los datos están en `data/listas.db` (SQLite). No se suben a GitHub: haz copia aparte.
- `.env` contiene secretos y nunca se sube.
- Comprobar que funciona: `curl http://localhost:8000/health`
