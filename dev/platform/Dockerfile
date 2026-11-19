# "VM in a container": Ubuntu 22.04 + the system packages installed by infra/vm/00 and 05.
# The project scripts (infra/vm/01..10) then run inside it unchanged, exactly as on the VM.
FROM ubuntu:22.04
ENV DEBIAN_FRONTEND=noninteractive TZ=UTC LANG=C.UTF-8
RUN apt-get update && apt-get install -y --no-install-recommends \
      sudo openjdk-8-jdk-headless openjdk-17-jdk-headless openssh-server openssh-client \
      rsync curl wget unzip ca-certificates python3 python3-venv python3-pip python3-dev \
      build-essential libsasl2-dev libsasl2-modules libssl-dev libffi-dev pkg-config \
      default-libmysqlclient-dev mysql-server mysql-client net-tools procps jq lsb-release \
      iproute2 nano less tzdata \
 && rm -rf /var/lib/apt/lists/*
# same user as on the VM, password-less sudo (the install scripts call sudo)
RUN useradd -m -s /bin/bash bigdata \
 && echo "bigdata ALL=(ALL) NOPASSWD:ALL" > /etc/sudoers.d/bigdata \
 && mkdir -p /run/sshd /var/run/mysqld && chown mysql:mysql /var/run/mysqld
USER bigdata
WORKDIR /home/bigdata/energy
CMD ["sleep", "infinity"]
