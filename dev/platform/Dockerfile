# "VM in a container": Ubuntu 22.04 + the system packages installed by infra/vm/00 and 05.
# The project scripts (infra/vm/01..10) then run inside it unchanged, exactly as on the VM.
# One layer per package group + apt retries: a dropped connection only costs that layer.
FROM ubuntu:22.04
ENV DEBIAN_FRONTEND=noninteractive TZ=UTC LANG=C.UTF-8
RUN printf 'Acquire::Retries "10";\nAcquire::http::Timeout "60";\n' > /etc/apt/apt.conf.d/80-retries \
 && apt-get update
RUN apt-get install -y --no-install-recommends sudo curl wget unzip ca-certificates rsync \
      openssh-server openssh-client net-tools procps jq lsb-release iproute2 nano less tzdata
RUN apt-get install -y --no-install-recommends openjdk-8-jdk-headless
RUN apt-get install -y --no-install-recommends openjdk-17-jdk-headless
RUN apt-get install -y --no-install-recommends mysql-server mysql-client
RUN apt-get install -y --no-install-recommends python3 python3-venv python3-pip python3-dev \
      build-essential libsasl2-dev libsasl2-modules libssl-dev libffi-dev pkg-config default-libmysqlclient-dev
# same user as on the VM, password-less sudo (the install scripts call sudo)
RUN useradd -m -s /bin/bash bigdata \
 && echo "bigdata ALL=(ALL) NOPASSWD:ALL" > /etc/sudoers.d/bigdata \
 && mkdir -p /run/sshd /var/run/mysqld && chown mysql:mysql /var/run/mysqld
USER bigdata
WORKDIR /home/bigdata/energy
CMD ["sleep", "infinity"]
