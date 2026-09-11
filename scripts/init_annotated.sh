#!/bin/bash
# Shebang：指定用 Bash 解释器执行本脚本。`#!/usr/bin/env bash` 兼容性更好，但 #!/bin/bash 也可。

# AAP Initialization Script for Bash/Linux/macOS
# This script helps set up the environment for the AAP project
# AAP 项目的一键初始化脚本：交互生成 .env 安全变量、准备 docker/volumes 目录、拉取所需 Docker 镜像。

set -e
# 启用 "errexit"：脚本中任何命令返回非 0 退出码时立即终止脚本，避免错误被静默忽略。
umask 077
# 设置文件创建权限掩码为 077：新建的文件只有所有者可读写（所有者 rw-，组 ---，其他 ---）。
# 这样生成的 .env 不会意外泄露给同机其他用户。

# ---------------------------------------------------------------------------
# generate_hex：生成指定长度的随机十六进制字符串，用作密钥/Token
# 参数：$1 —— 字节长度（输出字符数 = 长度 * 2，因为每字节是 2 个十六进制字符）
# ---------------------------------------------------------------------------
generate_hex() {
    local length="$1"
    # 用 local 将 length 限定为函数内局部变量，不污染全局作用域。
    if command -v openssl >/dev/null 2>&1; then
        # 如果系统安装了 openssl，优先使用它——加密强度更高。
        # `command -v` 检查命令是否存在；>/dev/null 2>&1 丢弃 stdout 与 stderr。
        openssl rand -hex "$length"
        # openssl rand -hex N 会生成 N 字节随机数并输出为 2N 个十六进制字符。
    else
        # 回退方案：用 /dev/urandom + tr + head 组合生成。
        # tr -dc 'a-f0-9' 从 /dev/urandom 输出中只保留十六进制字符；head -c $((length * 2)) 截取所需长度。
        tr -dc 'a-f0-9' < /dev/urandom | head -c $((length * 2))
    fi
}

# ---------------------------------------------------------------------------
# set_env_value：在 .env 中写入或更新一个 KEY=VALUE 行
# 如果 key 已存在则替换 value；不存在则追加到文件末尾。
# 参数：$1=变量名  $2=变量值
# ---------------------------------------------------------------------------
set_env_value() {
    local name="$1"
    local value="$2"

    if grep -Eq "^${name}=" .env; then
        # -E 启用扩展正则；-q 静默模式（只看是否匹配，不输出）。
        # "^${name}=" 表示一行以 "KEY=" 开头，排除 KEY 在值中间出现的误匹配。

        # 使用 awk 原地替换匹配行：
        # ① 通过 ENVIRON["ENV_VALUE"] 读取外部注入的 value（避免 awk 对特殊字符的转义问题）；
        # ② 用 -v name="$name" 把 shell 变量安全地传给 awk 变量；
        # ③ updated 标志确保只替换第一行（通常 .env 里一个 key 只出现一次）；
        # ④ 其他行原样 print；结果先写入 .env.tmp，再 mv 覆盖 .env，避免中途失败损坏原文件。
        ENV_VALUE="$value" awk -v name="$name" '
            $0 ~ "^" name "=" {
                if (!updated) {
                    print name "=" ENVIRON["ENV_VALUE"]
                    updated = 1
                }
                next
            }
            { print }
        ' .env > .env.tmp
        mv .env.tmp .env
    else
        # 不存在则追加一行，前面加一个换行，保证与前一个 key 之间有空行。
        printf '\n%s=%s\n' "$name" "$value" >> .env
    fi
}

# ---------------------------------------------------------------------------
# get_env_value：从 .env 文件中读取指定变量的值（不使用 source，避免副作用）
# 参数：$1=变量名
# 返回：该变量的值（字符串），若未找到则无输出
# ---------------------------------------------------------------------------
get_env_value() {
    local name="$1"
    # awk 逐行扫描：index($0, name "=") == 1 确保变量名在行首。
    # substr($0, length(name) + 2) 截取 "=" 之后的内容；found=1 确保只返回第一次出现的值。
    awk -v name="$name" '
        index($0, name "=") == 1 && !found {
            print substr($0, length(name) + 2)
            found = 1
        }
    ' .env
}

# ---------------------------------------------------------------------------
# trim_whitespace：去掉字符串首尾的空白字符（空格、Tab 等）
# 纯 Bash 参数展开实现，无外部进程开销。
# ---------------------------------------------------------------------------
trim_whitespace() {
    local value="$1"
    # "${value%%[![:space:]]*}"：从左往右，最短匹配到第一个非空白字符之前的前缀。
    # "${value#...}"：再用 "#" 移除这个前缀，就得到 "去掉前导空白" 的 value。
    value="${value#"${value%%[![:space:]]*}"}"
    # 同理：先取 "从右往左到最后一个非空白字符之后的后缀"，再用 "%" 去掉它，即去掉尾随空白。
    value="${value%"${value##*[![:space:]]}"}"
    printf '%s' "$value"
}

# ---------------------------------------------------------------------------
# security_secret_is_valid：校验安全密钥的质量
# 规则：① 不能含首尾空白；② 长度 ≥ 32；③ 不能用引号包裹；④ 不能与其他已存在密钥相同。
# 返回：0=有效  1=无效
# 参数：$1=待校验值  $2...=其他密钥（用于去重检查）
# ---------------------------------------------------------------------------
security_secret_is_valid() {
    local value="$1"
    shift
    # shift 把 $1 吃掉，原来的 $2..$N 变成新的 $1..，后续 "$@" 就只剩 "其他密钥"。
    local trimmed
    trimmed=$(trim_whitespace "$value")
    if [ "$value" != "$trimmed" ] || [ "${#value}" -lt 32 ]; then
        # 值与去空白后不同 → 含首尾空白；或长度不足 32 → 不合格。
        return 1
    fi
    case "$value" in
        \"*|*\"|\'*|*\') return 1 ;;
        # case glob 模式匹配：以双引号开头、以双引号结尾、以单引号开头、以单引号结尾 的情况，
        # 都视为不合格（防止用户复制粘贴时不小心带上 shell 引号）。
    esac
    local other
    for other in "$@"; do
        # "$@" 展开为所有剩余参数（其他密钥值）。
        if [ -n "$other" ] && [ "$value" = "$other" ]; then
            # other 非空 且 与当前 value 完全相同 → 密钥复用，不安全。
            return 1
        fi
    done
}

# ---------------------------------------------------------------------------
# read_security_secret：交互式让用户输入一个安全密钥，校验不通过就循环重试
# 支持直接按 Enter 自动生成一个 32 字节随机密钥
# 结果写入全局变量 SECURITY_SECRET_VALUE
# ---------------------------------------------------------------------------
read_security_secret() {
    local name="$1"
    shift
    local value
    while true; do
        # read -s 静默输入（不回显，适合密码场景）；-p 显示提示文字。
        read -s -p "Please enter your ${name} (press Enter to auto-generate): " value
        echo ""
        # 因为 -s 不回显，这里手动输出一个换行，避免后续提示和用户输入挤在一行。
        if [ -z "$value" ]; then
            # 用户按 Enter → 自动生成 32 字节 = 64 字符十六进制密钥。
            value=$(generate_hex 32)
            echo "Generated ${name} and saved it to .env."
        fi
        if security_secret_is_valid "$value" "$@"; then
            # 校验通过 → 写入全局变量供调用者取用，return 退出函数。
            SECURITY_SECRET_VALUE="$value"
            return
        fi
        echo "❌ ${name} must contain at least 32 non-whitespace characters and must not reuse another security secret."
    done
}

# ---------------------------------------------------------------------------
# ensure_security_secret：确保 .env 中某个安全密钥存在且合法
# 如果已存在且合格则直接返回；否则触发交互式输入 / 自动生成。
# 参数：$1=密钥名  $2...=其他密钥名（用于去重校验时读取它们的值）
# ---------------------------------------------------------------------------
ensure_security_secret() {
    local name="$1"
    shift
    local current
    current=$(get_env_value "$name")
    local other_values=()
    local other_name
    for other_name in "$@"; do
        # 先把其他密钥的当前值读出来放进数组。
        other_values+=("$(get_env_value "$other_name")")
    done
    if security_secret_is_valid "$current" "${other_values[@]}"; then
        # 已存在且合法 → 直接返回，不再询问。
        return
    fi

    # 缺失 / 过短 / 与其他密钥重复 → 进入交互式输入流程。
    echo "${name} is missing, too short, or reuses another security secret in .env."
    read_security_secret "$name" "${other_values[@]}"
    set_env_value "$name" "$SECURITY_SECRET_VALUE"
}

# ---------------------------------------------------------------------------
# validate_security_env：对 .env 中所有安全密钥做最终一致性校验
# 读取 JWT_SECRET_KEY、API_KEY_DERIVATION_SECRET、SANDBOX_PROVISIONER_TOKEN 三个密钥，
# 检查它们长度合规且互不相同。
# ---------------------------------------------------------------------------
validate_security_env() {
    local jwt_secret api_key_secret sandbox_secret
    jwt_secret=$(get_env_value "JWT_SECRET_KEY")
    api_key_secret=$(get_env_value "API_KEY_DERIVATION_SECRET")
    sandbox_secret=$(get_env_value "SANDBOX_PROVISIONER_TOKEN")

    # security_secret_is_valid 失败（返回 1）时执行 { echo ... >&2; return 1; }
    # && 短路：前一个失败则后面的 || 块执行。
    security_secret_is_valid "$jwt_secret" || {
        echo "JWT_SECRET_KEY must contain at least 32 non-whitespace characters." >&2
        return 1
    }
    security_secret_is_valid "$api_key_secret" "$jwt_secret" || {
        echo "API_KEY_DERIVATION_SECRET must be at least 32 characters and independent from JWT_SECRET_KEY." >&2
        return 1
    }
    security_secret_is_valid "$sandbox_secret" "$jwt_secret" "$api_key_secret" || {
        echo "SANDBOX_PROVISIONER_TOKEN must be at least 32 characters and independent from other security secrets." >&2
        return 1
    }
}

# ---------------------------------------------------------------------------
# ensure_required_api_env：确保 .env 中有 SILICONFLOW_API_KEY
# 如果已有则跳过；否则强制用户输入（不可为空）。
# ---------------------------------------------------------------------------
ensure_required_api_env() {
    if grep -Eq '^SILICONFLOW_API_KEY=.+' .env; then
        # .+ 表示 "=" 之后至少有一个字符；已存在有效值 → 直接返回。
        return
    fi

    echo "SILICONFLOW_API_KEY is missing in .env."
    while true; do
        read -s -p "Please enter your SILICONFLOW_API_KEY: " SILICONFLOW_API_KEY
        echo ""
        if [ -n "$SILICONFLOW_API_KEY" ]; then
            break
        fi
        echo "❌ API Key cannot be empty. Please try again."
    done
    set_env_value "SILICONFLOW_API_KEY" "$SILICONFLOW_API_KEY"
}

# ---------------------------------------------------------------------------
# ensure_jwt_env：确保 JWT 相关安全变量齐全且合法
# ---------------------------------------------------------------------------
ensure_jwt_env() {
    # 确保 JWT_SECRET_KEY 存在且合法（无其他密钥需要它去重，所以只传一个参数）。
    ensure_security_secret "JWT_SECRET_KEY"
    # 确保 API_KEY_DERIVATION_SECRET 存在，并且值不同于 JWT_SECRET_KEY（第二个参数就是它的值，
    # 但 ensure_security_secret 内部会通过 get_env_value 按名称再读一遍来做去重校验）。
    ensure_security_secret "API_KEY_DERIVATION_SECRET" "JWT_SECRET_KEY"

    if ! grep -Eq '^AAP_INSTANCE_ID=.+' .env; then
        # instance id 是部署实例的唯一标识；缺失则提示输入，允许回车自动生成。
        echo "AAP_INSTANCE_ID is missing in .env."
        read -p "Please enter your AAP_INSTANCE_ID (press Enter to auto-generate): " AAP_INSTANCE_ID
        if [ -z "$AAP_INSTANCE_ID" ]; then
            AAP_INSTANCE_ID="instance-$(generate_hex 8)"
            echo "Generated AAP_INSTANCE_ID and saved it to .env."
        fi

        set_env_value "AAP_INSTANCE_ID" "$AAP_INSTANCE_ID"
    fi
}

# ---------------------------------------------------------------------------
# ensure_sandbox_env：确保 SANDBOX_PROVISIONER_TOKEN 存在且与其他两个密钥不同
# ---------------------------------------------------------------------------
ensure_sandbox_env() {
    ensure_security_secret "SANDBOX_PROVISIONER_TOKEN" "JWT_SECRET_KEY" "API_KEY_DERIVATION_SECRET"
}

# ---------------------------------------------------------------------------
# CLI 分支：当脚本以 "--validate-security-env" 参数调用时，只做安全密钥校验然后退出
# （方便在 CI / pre-commit hook 中单独调用）。
# ---------------------------------------------------------------------------
if [ "${1:-}" = "--validate-security-env" ]; then
    if [ ! -f ".env" ]; then
        echo ".env does not exist" >&2
        exit 1
    fi
    validate_security_env
    exit 0
fi

# ---------------------------------------------------------------------------
# skip_existing_image：检查某个 Docker 镜像是否已在本地存在
# 存在 → 输出跳过消息并返回 0；不存在 → 返回 1 让调用者去 pull。
# ---------------------------------------------------------------------------
skip_existing_image() {
    local image="$1"

    # docker image inspect 返回 0=镜像存在，非 0=不存在。
    # ! 取反：不存在时 if 条件为真 → return 1。
    if ! docker image inspect "$image" >/dev/null 2>&1; then
        return 1
    fi

    echo "⏭️  ${image} already exists. Skipping pull."
    return 0
}

# ===========================================================================
# 主流程开始
# ===========================================================================
echo "🚀 Initializing AAP project..."
echo "=================================="

# Check if .env file exists
if [ -f ".env" ]; then
    # ---- 分支 A：.env 已存在 → 做增量校验/补全，不覆盖已有值 ----
    echo "✅ .env file already exists. Checking required settings."
    ensure_required_api_env
    ensure_jwt_env
    ensure_sandbox_env
    validate_security_env
    chmod 600 .env
    # 收紧 .env 权限：只有文件所有者可读写，组和其他用户无权访问。
else
    # ---- 分支 B：.env 不存在 → 完全交互式生成 ----
    echo "📝 .env file not found. Let's set up your environment variables."
    echo ""

    # Get SILICONFLOW_API_KEY
    echo "🔑 SiliconFlow API Key required"
    echo "Get your API key from: https://cloud.siliconflow.cn/i/Eo5yTHGJ"
    while true; do
        read -s -p "Please enter your SILICONFLOW_API_KEY: " SILICONFLOW_API_KEY
        echo ""
        if [ -z "$SILICONFLOW_API_KEY" ]; then
            echo "❌ API Key cannot be empty. Please try again."
        else
            break
        fi
    done

    # Get Web Search Provider and API Key (optional)
    echo ""
    echo "🔍 Web Search Provider (optional)"
    echo "1) doubao (Doubao Custom Search)"
    echo "2) tavily (Tavily Search)"
    read -p "Please select web search provider (1 for doubao, 2 for tavily, press Enter to skip): " SEARCH_CHOICE
    # read -p 不使用 -s，因为这里输入的是选项编号不是敏感信息。

    # 三个变量先置空，根据用户选择再填值。
    WEB_SEARCH_PROVIDER=""
    DOUBAO_SEARCH_API_KEY=""
    TAVILY_API_KEY=""

    if [ "$SEARCH_CHOICE" = "1" ] || [ "$SEARCH_CHOICE" = "doubao" ]; then
        WEB_SEARCH_PROVIDER="doubao"
        echo "Get your Doubao API Key from Volcengine Console https://console.volcengine.com/search-infinity/api-key"
        read -s -p "Please enter your DOUBAO_SEARCH_API_KEY: " DOUBAO_SEARCH_API_KEY
        echo ""
    elif [ "$SEARCH_CHOICE" = "2" ] || [ "$SEARCH_CHOICE" = "tavily" ]; then
        WEB_SEARCH_PROVIDER="tavily"
        echo "Get your Tavily API key from: https://app.tavily.com/"
        read -s -p "Please enter your TAVILY_API_KEY: " TAVILY_API_KEY
        echo ""
    fi

    # 交互式生成三个安全密钥（强制互不相同、长度 ≥ 32）。
    echo ""
    echo "JWT security settings"
    read_security_secret "JWT_SECRET_KEY"
    JWT_SECRET_KEY="$SECURITY_SECRET_VALUE"

    read_security_secret "API_KEY_DERIVATION_SECRET" "$JWT_SECRET_KEY"
    API_KEY_DERIVATION_SECRET="$SECURITY_SECRET_VALUE"

    # AAP_INSTANCE_ID 不是强安全密钥，但也走一遍生成逻辑。
    read -p "Please enter your AAP_INSTANCE_ID (press Enter to auto-generate): " AAP_INSTANCE_ID
    if [ -z "$AAP_INSTANCE_ID" ]; then
        AAP_INSTANCE_ID="instance-$(generate_hex 8)"
        echo "Generated AAP_INSTANCE_ID and saved it to .env."
    fi

    read_security_secret "SANDBOX_PROVISIONER_TOKEN" "$JWT_SECRET_KEY" "$API_KEY_DERIVATION_SECRET"
    SANDBOX_PROVISIONER_TOKEN="$SECURITY_SECRET_VALUE"

    # 使用 heredoc（<< EOF）一次性写入 .env 头部，后续再追加可选搜索 Provider 块。
    # cat > .env << EOF 的 > 表示覆盖写入（因为 .env 此时不存在）。
    cat > .env << EOF
# SiliconFlow API Key (required)
SILICONFLOW_API_KEY=${SILICONFLOW_API_KEY}

# Web Search Provider settings
EOF

    # 根据用户是否选择了搜索 Provider 来条件性追加。
    if [ -n "$WEB_SEARCH_PROVIDER" ]; then
        echo "WEB_SEARCH_PROVIDER=${WEB_SEARCH_PROVIDER}" >> .env
    fi
    if [ -n "$DOUBAO_SEARCH_API_KEY" ]; then
        echo "DOUBAO_SEARCH_API_KEY=${DOUBAO_SEARCH_API_KEY}" >> .env
    fi
    if [ -n "$TAVILY_API_KEY" ]; then
        echo "TAVILY_API_KEY=${TAVILY_API_KEY}" >> .env
    fi

    # 再次用 heredoc 追加 JWT / sandbox 安全变量块。
    cat >> .env << EOF

# JWT security settings
JWT_SECRET_KEY=${JWT_SECRET_KEY}
API_KEY_DERIVATION_SECRET=${API_KEY_DERIVATION_SECRET}
AAP_INSTANCE_ID=${AAP_INSTANCE_ID}
SANDBOX_PROVISIONER_TOKEN=${SANDBOX_PROVISIONER_TOKEN}
EOF

    validate_security_env
    # 最终校验一遍三个安全密钥的质量和独立性。
    chmod 600 .env
    echo "✅ .env file created successfully!"
fi

# ===========================================================================
# 创建 docker/volumes 目录结构
# ===========================================================================
echo ""
echo "📁 Preparing docker/volumes directories..."
echo "========================================"
mkdir -p \
  docker/volumes/aap/threads \
  # 用户线程/对话数据目录（API & Worker 共享的持久化存储）
  docker/volumes/aap/skill-sources \
  # 用户自定义技能源码目录
  docker/volumes/aap/skill-projections \
  # 技能投影/编译产物目录
  docker/volumes/postgresql \
  # PostgreSQL 数据持久化目录
  docker/volumes/redis \
  # Redis AOF/RDB 持久化目录
  docker/volumes/milvus/etcd \
  # Milvus 依赖的 etcd 元数据目录
  docker/volumes/milvus/minio \
  # Milvus 依赖的 MinIO 对象数据目录
  docker/volumes/milvus/minio_config \
  # MinIO 客户端配置目录
  docker/volumes/milvus/milvus \
  # Milvus 自身的数据目录
  docker/volumes/milvus/logs \
  # Milvus 日志目录
  docker/volumes/neo4j/data \
  # Neo4j 图数据库数据目录
  docker/volumes/neo4j/logs \
  # Neo4j 日志目录
  docker/volumes/paddlex
  # PaddleX 模型/数据持久化目录
echo "✅ docker/volumes directories ready."

# ===========================================================================
# 拉取 Docker 镜像
# ===========================================================================
echo ""
echo "📦 Pulling Docker images..."
echo "========================="

# 把所有需要的镜像名放在一个 Bash 数组里，方便后续 for 循环遍历。
images=(
    "python:3.13-slim"
    # API & Worker 服务构建的基础 Python 镜像
    "node:24-slim"
    # Web 前端 dev 构建的 Node 基础镜像
    "node:24-alpine"
    # Web 前端 prod 构建的 Alpine 版 Node 镜像（更小）
    "milvusdb/milvus:v2.5.6"
    # 向量数据库服务镜像
    "neo4j:5.26.29"
    # 图数据库服务镜像
    "minio/minio:RELEASE.2023-03-20T20-16-18Z"
    # Milvus 的对象存储后端
    "ghcr.io/astral-sh/uv:0.12.6"
    # API 构建阶段用的 uv 镜像（快速 Python 包管理器）
    "nginx:alpine"
    # sandbox-provisioner Dockerfile 可能依赖的 Nginx
    "quay.io/coreos/etcd:v3.5.5"
    # Milvus 的元数据存储后端
    "postgres:16"
    # 主业务数据库
    "redis:7.4.10-alpine"
    # 队列/缓存服务
)

# 遍历数组逐一拉取。"${images[@]}" 展开为每个元素独立的单词，处理含特殊字符的镜像名也安全。
for image in "${images[@]}"; do
    if skip_existing_image "$image"; then
        # 已存在就跳过，不重复 pull。
        continue
    fi

    echo "🔄 Pulling ${image}..."
    if bash scripts/pull_image.sh "$image"; then
        # 使用项目内置的 pull_image.sh 脚本（可能包含镜像源加速逻辑）。
        echo "✅ Successfully pulled ${image}"
    else
        echo "❌ Failed to pull ${image}"
        exit 1
    fi
done

# 沙箱镜像是私有仓库（企业专属），单独处理，不走公共 pull_image.sh 脚本。
sandbox_image="enterprise-public-cn-beijing.cr.volces.com/vefaas-public/all-in-one-sandbox:latest"
if ! skip_existing_image "$sandbox_image"; then
    echo "🔄 Pulling ${sandbox_image}..."
    docker pull "$sandbox_image"
    echo "✅ Successfully pulled ${sandbox_image}"
fi

# ===========================================================================
# 完成提示
# ===========================================================================
echo ""
echo "🎉 Initialization complete!"
echo "=========================="
echo "You can now run: docker compose up -d --build"
echo "This will start all services in development mode with hot-reload enabled."