#!/usr/bin/env bash
set -euo pipefail

if [[ ! -x "$0" && -f "$0" ]]; then
    echo "检测到脚本缺少执行权限，正在自动修复..."
    chmod +x "$0" 2>/dev/null || true
    exec bash "$0" "$@"
    exit $?
fi

if [[ "${EUID}" -ne 0 ]]; then
    echo "请使用 root 用户运行此脚本"
    exit 1
fi

DOCKER_REPO_URL_OFFICIAL="https://download.docker.com/linux/centos/docker-ce.repo"
DOCKER_REPO_URL_ALIYUN="https://mirrors.aliyun.com/docker-ce/linux/centos/docker-ce.repo"
DOCKER_REGISTRY_MIRRORS=(
    "https://docker.1ms.run"
    "https://docker.xuanyuan.me"
    "https://docker.m.daocloud.io"
)

USE_MIRROR="auto"
for arg in "$@"; do
    case "${arg}" in
        --use-mirror)  USE_MIRROR="yes" ;;
        --no-mirror)   USE_MIRROR="no" ;;
        -h|--help)
            cat <<EOF
用法: bash deploy_init.sh [选项]

选项:
  --use-mirror   强制使用国内镜像源 (阿里云)
  --no-mirror    强制使用 Docker 官方源
  -h, --help     显示帮助

默认行为: 自动检测网络连通性，国内服务器会自动使用镜像源。
EOF
            exit 0
            ;;
        *)
            echo "未知参数: ${arg}"
            exit 1
            ;;
    esac
done

detect_mirror() {
    echo "正在检测网络连通性..."
    if curl -sSf --connect-timeout 5 "${DOCKER_REPO_URL_OFFICIAL}" -o /dev/null 2>/dev/null; then
        echo "✓ 直连 Docker 官方源可用"
        return 1
    fi
    echo "✗ 直连 Docker 官方源不可达，将使用国内镜像"
    return 0
}

echo "========================================="
echo " AAP 部署环境初始化脚本"
echo " 目标系统: Rocky Linux 10"
echo " 安装内容: Docker, Docker Compose, Git"
echo "========================================="

if [[ "${USE_MIRROR}" == "auto" ]]; then
    detect_mirror && USE_MIRROR="yes" || USE_MIRROR="no"
fi

echo ""
echo "[1/6] 更新系统包索引..."
dnf makecache -y

echo ""
echo "[2/6] 安装 dnf-plugins-core..."
dnf install -y dnf-plugins-core

echo ""
echo "[3/6] 配置 Docker 仓库..."

if [[ "${USE_MIRROR}" == "yes" ]]; then
    echo "→ 使用阿里云镜像: ${DOCKER_REPO_URL_ALIYUN}"
    dnf config-manager --add-repo "${DOCKER_REPO_URL_ALIYUN}"
else
    echo "→ 使用官方源: ${DOCKER_REPO_URL_OFFICIAL}"
    dnf config-manager --add-repo "${DOCKER_REPO_URL_OFFICIAL}"
fi

echo ""
echo "[4/6] 安装 Docker 及 Docker Compose..."
dnf install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin

echo ""
echo "[5/6] 安装 Git..."
dnf install -y git

echo ""
echo "[6/6] 配置 Docker daemon..."
mkdir -p /etc/docker

daemon_config=''
daemon_config+='{'$'\n'
daemon_config+='  "storage-driver": "overlay2",'$'\n'
daemon_config+='  "log-driver": "json-file",'$'\n'
daemon_config+='  "log-opts": {'$'\n'
daemon_config+='    "max-size": "10m",'$'\n'
daemon_config+='    "max-file": "3"'$'\n'
daemon_config+='  }'

if [[ "${USE_MIRROR}" == "yes" ]]; then
    daemon_config+=','$'\n''  "registry-mirrors": ['$'\n'
    first=true
    for mirror in "${DOCKER_REGISTRY_MIRRORS[@]}"; do
        if [[ "${first}" == "true" ]]; then
            daemon_config+="    \"${mirror}\""
            first=false
        else
            daemon_config+=','$'\n'"    \"${mirror}\""
        fi
    done
    daemon_config+=$'\n''  ]'
fi

daemon_config+=$'\n''}'

printf '%s\n' "${daemon_config}" > /etc/docker/daemon.json
echo "→ 已写入 /etc/docker/daemon.json"

echo ""
echo "启动 Docker 服务并设置开机自启..."
systemctl daemon-reload
systemctl enable --now docker

echo ""
echo "========================================="
echo " 初始化完成！"
echo "========================================="
echo " Docker 版本:      $(docker --version)"
echo " Docker Compose:   $(docker compose version)"
echo " Git 版本:         $(git --version)"
echo ""
if [[ "${USE_MIRROR}" == "yes" ]]; then
    echo " 已启用国内镜像加速 ✓"
    for mirror in "${DOCKER_REGISTRY_MIRRORS[@]}"; do
        echo "   · ${mirror}"
    done
fi
echo ""
echo " 提示: 如需非 root 用户使用 Docker，执行："
echo "   usermod -aG docker <用户名>"
echo " 然后重新登录生效。"
echo "========================================="