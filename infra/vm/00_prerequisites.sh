#!/usr/bin/env bash
# Reference VM — step 0: system packages, Java 8 + 17, SSH to localhost, folders, downloads.
# Ubuntu 22.04 LTS, run as the normal user (with sudo):  bash infra/vm/00_prerequisites.sh
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
source "$HERE/env.sh"

sudo apt-get update
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y \
     openjdk-8-jdk openjdk-17-jdk openssh-server openssh-client rsync curl wget unzip \
     python3 python3-venv python3-pip python3-dev build-essential libsasl2-dev libsasl2-modules \
     libssl-dev libffi-dev pkg-config default-libmysqlclient-dev \
     net-tools procps jq
# Java 8 as the system default (Hadoop 3.3.6 / Hive 4.0.1 / Flume / Sqoop)
sudo update-alternatives --set java "$JAVA8_HOME/jre/bin/java" || true

# Hadoop start scripts use ssh localhost without password
mkdir -p ~/.ssh && chmod 700 ~/.ssh
[ -f ~/.ssh/id_rsa ] || ssh-keygen -t rsa -N "" -f ~/.ssh/id_rsa
grep -qf ~/.ssh/id_rsa.pub ~/.ssh/authorized_keys 2>/dev/null || cat ~/.ssh/id_rsa.pub >> ~/.ssh/authorized_keys
chmod 600 ~/.ssh/authorized_keys
sudo systemctl enable --now ssh 2>/dev/null || sudo service ssh start
ssh -o StrictHostKeyChecking=accept-new -o BatchMode=yes localhost true

sudo mkdir -p "$BIGDATA_HOME" "$BIGDATA_DATA"
sudo chown -R "$USER":"$USER" "$BIGDATA_HOME"
mkdir -p "$BIGDATA_LOGS"

# Python venv shared by the producer, the log generator and PySpark
python3 -m venv "$PROJECT_VENV"
"$PROJECT_VENV/bin/pip" install --upgrade pip
"$PROJECT_VENV/bin/pip" install confluent-kafka pandas pyarrow

LINE="source $HERE/env.sh"
grep -qxF "$LINE" ~/.bashrc || echo "$LINE" >> ~/.bashrc

# all Apache archives in one go (cached, resumable)
[ "${SKIP_DOWNLOAD:-0}" = 1 ] || bash "$HERE/download_all.sh" "$BIGDATA_DOWNLOADS"
echo "OK — open a new shell (or 'source ~/.bashrc') then run 01_hadoop.sh"
