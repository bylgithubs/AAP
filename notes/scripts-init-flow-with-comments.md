# AAP 初始化脚本详解

本文档涵盖两个核心初始化脚本的执行流程、逐行注释源代码，以及它们之间的协作关系。

---

## 一、脚本概览

| 脚本 | 路径 | 核心职责 |
|:---:|:---|:---|
| **init** | `scripts/init_annotated.sh` | 首次部署初始化：交互生成 `.env` → 创建 Docker 持久化目录 → 拉取所需 Docker 镜像 |
| **init_dev** | `scripts/dev/init_dev_annotated.sh` | 本地开发模式初始化：校验路径一致性 → 创建运行时目录 → 从数据库预创建用户工作目录 |

---

## 二、脚本 1：`scripts/init_annotated.sh` 执行流程

```
① 启动阶段
├── 设置 shell 安全选项
│   ├── set -e          → 任何命令失败立即退出
│   └── umask 077       → 新建文件权限仅所有者可读写（保护 .env）
│
├── 定义辅助函数（按需调用）
│   ├── generate_hex()              → openssl/urandom 生成随机密钥
│   ├── set_env_value()             → 在 .env 中写入/更新 KEY=VALUE
│   ├── get_env_value()             → 从 .env 读取指定变量
│   ├── trim_whitespace()           → 去掉首尾空白
│   ├── security_secret_is_valid()  → 校验密钥质量（长度≥32、无引号、不复用）
│   ├── read_security_secret()      → 交互式输入/自动生成安全密钥
│   ├── ensure_security_secret()    → 确保 .env 中某密钥存在且合法
│   ├── validate_security_env()     → 最终校验三个密钥互不相同
│   ├── ensure_required_api_env()   → 确保 SILICONFLOW_API_KEY 存在
│   ├── ensure_jwt_env()            → 确保 JWT 相关变量齐全
│   ├── ensure_sandbox_env()        → 确保沙箱 token 存在
│   └── skip_existing_image()       → 检查 Docker 镜像是否已存在
│
└── CLI 参数分支
    └── --validate-security-env → 仅校验 .env 密钥后退出（用于 CI/pre-commit）

② 主流程分支（根据 .env 是否存在）
│
├── 【分支 A】.env 已存在 → 增量补全，不覆盖已有值
│   ├── ensure_required_api_env()  → 补 SILICONFLOW_API_KEY
│   ├── ensure_jwt_env()           → 补 JWT_SECRET_KEY / API_KEY_DERIVATION_SECRET / AAP_INSTANCE_ID
│   ├── ensure_sandbox_env()       → 补 SANDBOX_PROVISIONER_TOKEN
│   ├── validate_security_env()    → 最终一致性校验
│   └── chmod 600 .env             → 收紧文件权限
│
└── 【分支 B】.env 不存在 → 完全交互式生成
    ├── 强制输入 SILICONFLOW_API_KEY（AI 模型 API）
    ├── 可选：配置 Web 搜索提供商
    │   ├── doubao（豆包自定义搜索）
    │   └── tavily（Tavily 搜索）
    ├── 交互式生成三个安全密钥（强制互不相同）
    │   ├── JWT_SECRET_KEY        → JWT 签名密钥
    │   ├── API_KEY_DERIVATION_SECRET → API Key 派生密钥
    │   └── SANDBOX_PROVISIONER_TOKEN → 沙箱调度 token
    ├── 生成 AAP_INSTANCE_ID（回车自动生成 instance-xxx）
    ├── 写入 .env 文件
    │   ├── heredoc 写入头部（API Key + 搜索配置）
    │   └── heredoc 追加安全密钥块
    └── validate_security_env() → 最终校验

③ 创建 Docker 持久化目录
└── mkdir -p docker/volumes/{...}  → 预创建 13 个目录：
    ├── aap/threads/skill-sources/skill-projections  → 业务数据
    ├── postgresql/redis                              → 数据库/缓存
    ├── milvus/{etcd,minio,milvus,logs}               → 向量数据库
    ├── neo4j/{data,logs}                             → 图数据库
    └── paddlex                                       → 模型数据

④ 拉取 Docker 镜像
├── images=(...) 定义 11 个公共镜像
│   ├── python:3.13-slim / node:24-slim/alpine → 构建基础镜像
│   ├── milvusdb/milvus / neo4j / minio → 数据服务
│   ├── postgres:16 / redis:7 → 主数据库/缓存
│   ├── uv:0.12.6 → Python 包管理
│   └── etcd / nginx → 辅助服务
├── for 循环逐个 pull（已存在则跳过）
│   └── 使用项目内置的 scripts/pull_image.sh（含镜像源加速）
└── 单独拉取沙箱镜像（私有仓库）
    enterprise-public-cn-beijing.cr.volces.com/.../all-in-one-sandbox:latest

⑤ 完成提示
└── 输出 docker compose up -d --build 启动命令
```

---

## 三、脚本 2：`scripts/dev/init_dev_annotated.sh` 执行流程

```
① 环境准备
├── set -euo pipefail  → 三重安全保护（errexit + nounset + pipefail）
├── 解析关键路径
│   ├── PROJECT_ROOT → 脚本往上两级 → 项目根
│   ├── BACKEND_DIR  → PROJECT_ROOT/backend
│   └── ENV_FILE     → PROJECT_ROOT/.env
│
├── 校验 .env 存在性
│   └── 不存在 → 提示先跑 scripts/init.sh → exit 1
│
└── 加载 .env
    ├── set -a + source .env + set +a
    └── set -a 让所有变量自动 export，Python 子进程才能读到

② 路径解析与一致性校验
│
├── resolve_dir() 辅助函数
│   ├── 入参：环境变量名 + 默认值
│   ├── 逻辑：
│   │   ├── 读取 ${!name}（间接展开）
│   │   ├── 空值 → 用默认值
│   │   ├── /* 开头 → 已是绝对路径，直接返回
│   │   └── 相对路径 → 去掉前导 ./，拼接 PROJECT_ROOT
│   └── 目的：把 .env 里的相对/绝对路径统一解析成规范绝对路径
│
├── 解析三个目录
│   ├── USER_DATA_DIR   = resolve_dir AAP_USER_DATA_DIR ""        → 用户数据目录
│   ├── RUNTIME_DIR     = resolve_dir AAP_RUNTIME_DIR ""          → 运行时临时目录
│   └── AAP_STATE_DIR  = resolve_dir AAP_STATE_DIR "./docker/volumes" → 持久化根目录
│
├── 关键路径推导
│   └── EXPECTED_DOCKER_USER_DATA = AAP_STATE_DIR/aap/threads
│       这个路径是 Docker Compose 里 sandbox-provisioner 挂载到容器内的物理目录
│
└── 一致性校验（仅当 USER_DATA_DIR 非空时）
    ├── pwd -P 解析 symlink → 得到真实物理路径
    ├── 比较 USER_DATA_DIR 和 EXPECTED_DOCKER_USER_DATA 的真实路径
    ├── 不一致 → ⚠️ 警告：
    │   本地 API/Worker 和 Docker 沙箱对不上文件目录
    │   修复方案：AAP_USER_DATA_DIR=./docker/volumes/aap/threads
    └── 一致 → ✅ 通过

③ 创建运行时目录
└── mkdir -p "${RUNTIME_DIR}" "${USER_DATA_DIR}"
    注意：如果这两个变量为空，mkdir -p "" 会报错（set -e 会退出）——
    这实际上是一种保护，强制开发者显式设置 AAP_USER_DATA_DIR

④ 确保 backend/.env 符号链接
├── 目标：backend/.env
├── 逻辑：
│   ├── 不存在 → 创建 symlink → 指向 PROJECT_ROOT/.env
│   ├── 存在但 readlink 目标不匹配 → 强制重建
│   └── 已正确链接 → 跳过
└── 目的：让 backend 下的 API & Worker 能通过 backend/.env 读取环境变量

⑤ 预创建数据库中的用户工作目录
│
├── 检查 Python
│   ├── command -v PYTHON → 找不到则 exit 1
│   └── 优先用 backend/.venv/bin/python → 没有则回退系统 python3
│
└── 子 shell 中执行 Python 脚本
    ( cd backend && set -a && source .env && python - <<PYEOF )
    
    Python 脚本做的事：
    ├── 导入 pg_manager + ensure_user_workspace + ensure_bound_user_workdir
    │
    ├── 初始化 PostgreSQL 连接池
    │   └── 连接失败 → 打印 skip 提示，不致命退出
    │
    ├── 查询数据库
    │   ├── SELECT uid FROM users
    │   └── SELECT uid, workdir_path FROM projects
    │
    ├── 空库检测
    │   └── 既无用户也无项目 → 提示先跑 seed_initial_users.py
    │
    ├── 预创建用户 workspace
    │   for uid in users:
    │       ensure_user_workspace(uid)
    │       创建 <AAP_USER_DATA_DIR>/<uid>/ 目录结构
    │
    ├── 绑定项目 workdir
    │   for uid, workdir_path in projects:
    │       ensure_bound_user_workdir(uid, workdir_path)
    │       在用户 workspace 下绑定/创建 workdir_path 指向的目录
    │
    └── 输出统计：X users, Y workdirs

⑥ 完成提示
└── 输出本地启动命令（6 个步骤）：
    PostgreSQL → Redis → MinIO → API(uvicorn) → Worker(arq) → Web(pnpm dev)
    或者 docker compose up -d --build
```

---

## 四、两个脚本的协作关系

```
scripts/init_annotated.sh          scripts/dev/init_dev_annotated.sh
┌─────────────────────┐          ┌──────────────────────────────────────┐
│  首次部署初始化      │          │  本地开发模式初始化                    │
│                     │          │                                      │
│  ① 交互式生成 .env  │──.env──▶ │  ① 读取并校验 .env                    │
│  ② 创建 docker/volumes│         │  ② 路径一致性校验（本地 vs Docker 沙箱）│
│  ③ 拉取 Docker 镜像  │          │  ③ 创建运行时目录                      │
│  ④ 完成             │          │  ④ backend/.env symlink               │
└─────────────────────┘          │  ⑤ 从数据库预创建用户工作目录          │
                                 └──────────────────────────────────────┘
```

**典型使用顺序**：
1. 新机器 → `bash scripts/init.sh`
2. 日常本地开发 → `bash scripts/dev/init_dev.sh` → 分别启动 PostgreSQL/Redis/MinIO/API/Worker/Web

---

## 五、执行速查表

| 顺序 | `init_annotated.sh`（部署初始化） | `init_dev_annotated.sh`（本地开发初始化） |
|:----:|:--------------------------------|:----------------------------------------|
| 1 | `set -e` + `umask 077` 安全加固 | `set -euo pipefail` 三重安全加固 |
| 2 | 定义 12 个辅助函数 | 解析 PROJECT_ROOT / BACKEND_DIR / ENV_FILE |
| 3 | CLI 参数分支（`--validate-security-env`） | 校验 `.env` 存在性 |
| 4 | `.env` 存在性检查 → 分支 A 增量补全 / 分支 B 交互式生成 | 加载 `.env`（`set -a` + `source`） |
| 5 | 强制/交互输入 `SILICONFLOW_API_KEY` | `resolve_dir()` 解析路径 |
| 6 | 可选配置 Web 搜索 Provider | 路径一致性校验（本地 vs Docker 沙箱） |
| 7 | 交互式生成 3 个安全密钥 | `mkdir -p` 创建运行时目录 |
| 8 | heredoc 写入 `.env` | `ln -sf` 创建 `backend/.env` symlink |
| 9 | `mkdir -p docker/volumes/{...}` 创建 13 个目录 | 子 shell 内嵌 Python → 从 DB 预创建工作目录 |
| 10 | for 循环拉取 11 个公共 Docker 镜像 | 输出本地启动命令 |
| 11 | 单独拉取私有沙箱镜像 | — |
| 12 | 输出 `docker compose up -d --build` 提示 | — |

---

## 六、脚本 1 逐行注释源码：`scripts/init_annotated.sh`

```bash
#!/bin/bash                                    # 指定用 Bash 解释器执行本脚本（/usr/bin/env bash 跨平台兼容性更好，也可换成它）
# Shebang：指定 Bash 解释器
# AAP 项目一键初始化脚本：交互生成 .env、准备 Docker 目录、拉取镜像

set -e                                         # 启用 errexit：任何命令返回非 0 退出码时立即终止脚本，防止错误被静默忽略
umask 077                                      # 设置文件权限掩码为 077：新建文件仅所有者可读写（rwx------），保护后续生成的 .env 密钥文件


# ═══════════════════════════════════════════════════════════════════════════
# 以下为函数定义（脚本加载时只"登记"，不执行函数体；被调用时才执行）
# ═══════════════════════════════════════════════════════════════════════════

# generate_hex：生成指定字节长度的随机十六进制字符串，用作密钥/Token
# 参数 $1 —— 字节长度（输出字符数 = 长度 × 2，每字节对应 2 个十六进制字符）
generate_hex() {
    local length="$1"                          # local 限定 length 为函数内局部变量，避免污染全局
    if command -v openssl >/dev/null 2>&1; then # 检查系统是否有 openssl（>/dev/null 2>&1 丢弃所有输出）
        openssl rand -hex "$length"            # 优先用 openssl 生成——加密强度更高
    else                                       # openssl 不存在时的回退方案
        tr -dc 'a-f0-9' < /dev/urandom | head -c $((length * 2))
        # /dev/urandom：Linux 加密安全的随机数生成器
        # tr -dc 'a-f0-9'：只保留十六进制字符（d=delete, c=complement）
        # head -c N：截取前 N 个字符，N = 字节长度 × 2
    fi
}

# set_env_value：在 .env 中写入或更新一个 KEY=VALUE 行
# 如果 key 已存在则替换 value；不存在则追加到文件末尾
# 参数：$1=变量名  $2=变量值
set_env_value() {
    local name="$1"                            # 变量名（如 JWT_SECRET_KEY）
    local value="$2"                           # 变量值

    if grep -Eq "^${name}=" .env; then         # -E 扩展正则；-q 静默模式；^ 确保 KEY 在行首
        # 用 awk 原地替换匹配行：
        # ① 通过 ENVIRON["ENV_VALUE"] 读取外部注入的 value（避免 awk 对特殊字符的转义问题）
        # ② -v name="$name" 把 shell 变量安全地传给 awk 变量
        # ③ updated 标志确保只替换第一行（.env 里一个 key 通常只出现一次）
        # ④ 其他行原样 print；先写 .env.tmp 再 mv 覆盖，避免中途失败损坏原文件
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
        mv .env.tmp .env                       # 原子替换：临时文件写入成功后才覆盖 .env
    else
        printf '\n%s=%s\n' "$name" "$value" >> .env  # 不存在则追加，前加空行使可读性更好
    fi
}

# get_env_value：从 .env 文件读取指定变量的值（不用 source，避免副作用）
# 参数：$1=变量名
# 返回：该变量的值字符串，未找到则无输出
get_env_value() {
    local name="$1"
    awk -v name="$name" '
        index($0, name "=") == 1 && !found {   # index()==1 确保变量名在行首；!found 确保只取第一次
            print substr($0, length(name) + 2) # 截取 "=" 之后的全部内容
            found = 1
        }
    ' .env
}

# trim_whitespace：去掉字符串首尾的空白字符（空格、Tab）
# 纯 Bash 参数展开实现，无外部进程开销
trim_whitespace() {
    local value="$1"
    value="${value#"${value%%[![:space:]]*}"}"  # 去掉前导空白：先取"从左到第一个非空白前的前缀"，再用 # 移除这个前缀
    value="${value%"${value##*[![:space:]]}"}"  # 去掉尾随空白：先取"从右到最后一个非空白后的后缀"，再用 % 移除这个后缀
    printf '%s' "$value"                         # printf %s 比 echo 更安全（echo 可能对 -n 等特殊处理）
}

# security_secret_is_valid：校验安全密钥的质量
# 规则：① 不能含首尾空白 ② 长度 ≥ 32 ③ 不能用引号包裹 ④ 不能与其他已存在密钥相同
# 返回：0=有效  1=无效
# 参数：$1=待校验值  $2...=其他密钥（用于去重检查）
security_secret_is_valid() {
    local value="$1"
    shift                                       # shift 吃掉 $1，原 $2..$N 变成新的 $1..，后续 "$@" 就只剩"其他密钥"
    local trimmed
    trimmed=$(trim_whitespace "$value")
    if [ "$value" != "$trimmed" ] || [ "${#value}" -lt 32 ]; then  # 值≠去空白后的值 → 含首尾空白；或长度<32
        return 1
    fi
    case "$value" in                            # case glob 模式匹配
        \"*|*\"|\'*|*\') return 1 ;;             # 以 " 开头、以 " 结尾、以 ' 开头、以 ' 结尾 → 视为不合格
    esac
    local other
    for other in "$@"; do                       # "$@" 展开为所有剩余参数（其他密钥值）
        if [ -n "$other" ] && [ "$value" = "$other" ]; then  # other 非空 且 与当前 value 完全相同 → 密钥复用，不安全
            return 1
        fi
    done
}

# read_security_secret：交互式让用户输入一个安全密钥，校验不通过就循环重试
# 支持直接按 Enter 自动生成 32 字节随机密钥
# 结果写入全局变量 SECURITY_SECRET_VALUE
read_security_secret() {
    local name="$1"
    shift
    local value
    while true; do                              # 无限循环直到校验通过
        read -s -p "Please enter your ${name} (press Enter to auto-generate): " value
        # read -s：静默输入（不回显，适合密码场景）；-p：显示提示文字
        echo ""                                 # -s 不回显，这里手动输出换行，避免后续提示挤在一起
        if [ -z "$value" ]; then                # 用户按 Enter → value 为空
            value=$(generate_hex 32)            # 自动生成 32 字节 = 64 字符十六进制密钥
            echo "Generated ${name} and saved it to .env."
        fi
        if security_secret_is_valid "$value" "$@"; then  # 校验通过
            SECURITY_SECRET_VALUE="$value"      # 写入全局变量供调用者取用
            return                              # 退出函数
        fi
        echo "❌ ${name} must contain at least 32 non-whitespace characters and must not reuse another security secret."
    done
}

# ensure_security_secret：确保 .env 中某个安全密钥存在且合法
# 如果已存在且合格则直接返回；否则触发交互式输入/自动生成
# 参数：$1=密钥名  $2...=其他密钥名（用于去重校验时读取它们的值）
ensure_security_secret() {
    local name="$1"
    shift
    local current
    current=$(get_env_value "$name")            # 读取 .env 中该密钥当前值
    local other_values=()                       # 用数组存其他密钥当前值
    local other_name
    for other_name in "$@"; do                  # 遍历其他密钥名，逐个读取当前值
        other_values+=("$(get_env_value "$other_name")")
    done
    if security_secret_is_valid "$current" "${other_values[@]}"; then  # 已存在且合法
        return                                  # 直接返回，不询问用户
    fi

    # 缺失 / 过短 / 与其他密钥重复 → 进入交互式输入流程
    echo "${name} is missing, too short, or reuses another security secret in .env."
    read_security_secret "$name" "${other_values[@]}"  # 交互输入
    set_env_value "$name" "$SECURITY_SECRET_VALUE"     # 写入 .env
}

# validate_security_env：对 .env 中所有安全密钥做最终一致性校验
# 检查三个密钥长度合规且互不相同
validate_security_env() {
    local jwt_secret api_key_secret sandbox_secret
    jwt_secret=$(get_env_value "JWT_SECRET_KEY")
    api_key_secret=$(get_env_value "API_KEY_DERIVATION_SECRET")
    sandbox_secret=$(get_env_value "SANDBOX_PROVISIONER_TOKEN")

    # security_secret_is_valid 失败（返回 1）时执行 { echo ... >&2; return 1; }
    # && 短路：前一个失败则后面的 || 块执行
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

# ensure_required_api_env：确保 .env 中有 SILICONFLOW_API_KEY
# 如果已有则跳过；否则强制用户输入（不可为空）
ensure_required_api_env() {
    if grep -Eq '^SILICONFLOW_API_KEY=.+' .env; then  # .+ 表示 "=" 之后至少有一个字符
        return                                  # 已存在有效值 → 直接返回
    fi

    echo "SILICONFLOW_API_KEY is missing in .env."
    while true; do                              # 一直循环直到输入非空
        read -s -p "Please enter your SILICONFLOW_API_KEY: " SILICONFLOW_API_KEY
        echo ""
        if [ -n "$SILICONFLOW_API_KEY" ]; then  # -n 判断非空
            break
        fi
        echo "❌ API Key cannot be empty. Please try again."
    done
    set_env_value "SILICONFLOW_API_KEY" "$SILICONFLOW_API_KEY"
}

# ensure_jwt_env：确保 JWT 相关安全变量齐全且合法
ensure_jwt_env() {
    ensure_security_secret "JWT_SECRET_KEY"                          # 确保 JWT 签名密钥存在（无需对其他密钥去重）
    ensure_security_secret "API_KEY_DERIVATION_SECRET" "JWT_SECRET_KEY"  # 确保 API Key 派生密钥存在，且值不同于 JWT_SECRET_KEY

    if ! grep -Eq '^AAP_INSTANCE_ID=.+' .env; then  # instance id 是部署实例的唯一标识；缺失则提示输入
        echo "AAP_INSTANCE_ID is missing in .env."
        read -p "Please enter your AAP_INSTANCE_ID (press Enter to auto-generate): " AAP_INSTANCE_ID
        if [ -z "$AAP_INSTANCE_ID" ]; then     # 用户按 Enter → 自动生成
            AAP_INSTANCE_ID="instance-$(generate_hex 8)"
            echo "Generated AAP_INSTANCE_ID and saved it to .env."
        fi
        set_env_value "AAP_INSTANCE_ID" "$AAP_INSTANCE_ID"
    fi
}

# ensure_sandbox_env：确保 SANDBOX_PROVISIONER_TOKEN 存在且与其他两个密钥不同
ensure_sandbox_env() {
    ensure_security_secret "SANDBOX_PROVISIONER_TOKEN" "JWT_SECRET_KEY" "API_KEY_DERIVATION_SECRET"
}

# skip_existing_image：检查某个 Docker 镜像是否已在本地存在
# 存在 → 输出跳过消息并返回 0；不存在 → 返回 1 让调用者去 pull
skip_existing_image() {
    local image="$1"
    if ! docker image inspect "$image" >/dev/null 2>&1; then  # docker inspect 返回 0=存在，非 0=不存在；! 取反
        return 1                                # 不存在
    fi
    echo "⏭️  ${image} already exists. Skipping pull."
    return 0                                    # 已存在
}


# ═══════════════════════════════════════════════════════════════════════════
# 以下为主流程代码（从上到下顺序执行）
# ═══════════════════════════════════════════════════════════════════════════

# ── 第 1 步：CLI 参数分支 ──────────────────────────────────────────────
if [ "${1:-}" = "--validate-security-env" ]; then  # 用 ${1:-} 防止 $1 未定义时触发 set -u 报错
    if [ ! -f ".env" ]; then
        echo ".env does not exist" >&2
        exit 1
    fi
    validate_security_env                     # 只做安全密钥校验然后退出（方便 CI / pre-commit hook 调用）
    exit 0
fi

# ── 第 2 步：启动提示 ─────────────────────────────────────────────────
echo "🚀 Initializing AAP project..."
echo "=================================="

# ── 第 3 步：.env 存在性检查（两大分支的分界点）───────────────────────
if [ -f ".env" ]; then                         # .env 已存在 → 分支 A：增量校验/补全，不覆盖已有值
    echo "✅ .env file already exists. Checking required settings."
    ensure_required_api_env                   # 补 SILICONFLOW_API_KEY
    ensure_jwt_env                            # 补 JWT 相关变量
    ensure_sandbox_env                        # 补沙箱 token
    validate_security_env                     # 最终一致性校验
    chmod 600 .env                            # 收紧 .env 权限：仅所有者可读写
else                                          # .env 不存在 → 分支 B：完全交互式生成
    echo "📝 .env file not found. Let's set up your environment variables."
    echo ""

    # 获取 SILICONFLOW_API_KEY（强制输入，不能为空）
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

    # 可选：配置 Web 搜索提供商
    echo ""
    echo "🔍 Web Search Provider (optional)"
    echo "1) doubao (Doubao Custom Search)"
    echo "2) tavily (Tavily Search)"
    read -p "Please select web search provider (1 for doubao, 2 for tavily, press Enter to skip): " SEARCH_CHOICE
    # 三个变量先置空，根据用户选择再填值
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

    # 交互式生成三个安全密钥（强制互不相同、长度 ≥ 32）
    echo ""
    echo "JWT security settings"
    read_security_secret "JWT_SECRET_KEY"                   # 无其他密钥需要去重，不传额外参数
    JWT_SECRET_KEY="$SECURITY_SECRET_VALUE"                  # 从全局变量取出

    read_security_secret "API_KEY_DERIVATION_SECRET" "$JWT_SECRET_KEY"  # 第二个参数：必须不同于 JWT_SECRET_KEY
    API_KEY_DERIVATION_SECRET="$SECURITY_SECRET_VALUE"

    # AAP_INSTANCE_ID 不是强安全密钥，但也走一遍生成逻辑
    read -p "Please enter your AAP_INSTANCE_ID (press Enter to auto-generate): " AAP_INSTANCE_ID
    if [ -z "$AAP_INSTANCE_ID" ]; then
        AAP_INSTANCE_ID="instance-$(generate_hex 8)"
        echo "Generated AAP_INSTANCE_ID and saved it to .env."
    fi

    read_security_secret "SANDBOX_PROVISIONER_TOKEN" "$JWT_SECRET_KEY" "$API_KEY_DERIVATION_SECRET"  # 必须不同于前两个
    SANDBOX_PROVISIONER_TOKEN="$SECURITY_SECRET_VALUE"

    # heredoc 一次性写入 .env 头部（.env 此时不存在，用 > 覆盖写入）
    cat > .env << EOF
# SiliconFlow API Key (required)
SILICONFLOW_API_KEY=${SILICONFLOW_API_KEY}

# Web Search Provider settings
EOF

    # 根据用户是否选择了搜索 Provider 来条件性追加
    if [ -n "$WEB_SEARCH_PROVIDER" ]; then
        echo "WEB_SEARCH_PROVIDER=${WEB_SEARCH_PROVIDER}" >> .env
    fi
    if [ -n "$DOUBAO_SEARCH_API_KEY" ]; then
        echo "DOUBAO_SEARCH_API_KEY=${DOUBAO_SEARCH_API_KEY}" >> .env
    fi
    if [ -n "$TAVILY_API_KEY" ]; then
        echo "TAVILY_API_KEY=${TAVILY_API_KEY}" >> .env
    fi

    # heredoc 追加 JWT / sandbox 安全变量块（用 >> 追加写入）
    cat >> .env << EOF

# JWT security settings
JWT_SECRET_KEY=${JWT_SECRET_KEY}
API_KEY_DERIVATION_SECRET=${API_KEY_DERIVATION_SECRET}
AAP_INSTANCE_ID=${AAP_INSTANCE_ID}
SANDBOX_PROVISIONER_TOKEN=${SANDBOX_PROVISIONER_TOKEN}
EOF

    validate_security_env                     # 最终校验一遍三个密钥的质量和独立性
    chmod 600 .env                            # 收紧 .env 权限
    echo "✅ .env file created successfully!"
fi

# ── 第 4 步：创建 docker/volumes 目录结构 ─────────────────────────────
echo ""
echo "📁 Preparing docker/volumes directories..."
echo "========================================"
mkdir -p \
  docker/volumes/aap/threads \               # 用户线程/对话数据目录（API & Worker 共享的持久化存储）
  docker/volumes/aap/skill-sources \         # 用户自定义技能源码目录
  docker/volumes/aap/skill-projections \     # 技能投影/编译产物目录
  docker/volumes/postgresql \                 # PostgreSQL 数据持久化目录
  docker/volumes/redis \                      # Redis AOF/RDB 持久化目录
  docker/volumes/milvus/etcd \                # Milvus 依赖的 etcd 元数据目录
  docker/volumes/milvus/minio \               # Milvus 依赖的 MinIO 对象数据目录
  docker/volumes/milvus/minio_config \         # MinIO 客户端配置目录
  docker/volumes/milvus/milvus \              # Milvus 自身的数据目录
  docker/volumes/milvus/logs \                # Milvus 日志目录
  docker/volumes/neo4j/data \                 # Neo4j 图数据库数据目录
  docker/volumes/neo4j/logs \                 # Neo4j 日志目录
  docker/volumes/paddlex                      # PaddleX 模型/数据持久化目录
echo "✅ docker/volumes directories ready."

# ── 第 5 步：拉取 Docker 镜像 ─────────────────────────────────────────
echo ""
echo "📦 Pulling Docker images..."
echo "========================="

# 把所有需要的公共镜像名放在 Bash 数组里，方便后续 for 循环遍历
images=(
    "python:3.13-slim"                        # API & Worker 服务构建的基础 Python 镜像
    "node:24-slim"                            # Web 前端 dev 构建的 Node 基础镜像
    "node:24-alpine"                          # Web 前端 prod 构建的 Alpine 版 Node 镜像（更小）
    "milvusdb/milvus:v2.5.6"                  # 向量数据库服务镜像
    "neo4j:5.26.29"                           # 图数据库服务镜像
    "minio/minio:RELEASE.2023-03-20T20-16-18Z" # Milvus 的对象存储后端
    "ghcr.io/astral-sh/uv:0.12.6"             # API 构建阶段用的 uv 镜像（快速 Python 包管理器）
    "nginx:alpine"                            # sandbox-provisioner Dockerfile 可能依赖的 Nginx
    "quay.io/coreos/etcd:v3.5.5"              # Milvus 的元数据存储后端
    "postgres:16"                             # 主业务数据库
    "redis:7.4.10-alpine"                     # 队列/缓存服务
)

# 遍历数组逐一拉取。"${images[@]}" 展开为每个元素独立的单词，处理含特殊字符的镜像名也安全
for image in "${images[@]}"; do
    if skip_existing_image "$image"; then      # 已存在就跳过
        continue
    fi

    echo "🔄 Pulling ${image}..."
    if bash scripts/pull_image.sh "$image"; then  # 使用项目内置脚本（可能含镜像源加速逻辑）
        echo "✅ Successfully pulled ${image}"
    else
        echo "❌ Failed to pull ${image}"
        exit 1
    fi
done

# 沙箱镜像是私有仓库（企业专属），单独处理，不走公共 pull_image.sh 脚本
sandbox_image="enterprise-public-cn-beijing.cr.volces.com/vefaas-public/all-in-one-sandbox:latest"
if ! skip_existing_image "$sandbox_image"; then
    echo "🔄 Pulling ${sandbox_image}..."
    docker pull "$sandbox_image"
    echo "✅ Successfully pulled ${sandbox_image}"
fi

# ── 第 6 步：完成提示 ─────────────────────────────────────────────────
echo ""
echo "🎉 Initialization complete!"
echo "=========================="
echo "You can now run: docker compose up -d --build"
echo "This will start all services in development mode with hot-reload enabled."
```

---

## 七、脚本 2 逐行注释源码：`scripts/dev/init_dev_annotated.sh`

```bash
#!/usr/bin/env bash                            # 跨平台兼容性更好的 shebang（让 env 在 PATH 里找 bash）
# AAP 本地开发环境初始化：在 Docker 外运行 API + Worker 时，准备运行时目录、校验路径一致性、
# 预创建用户工作目录（从数据库读取 uid）

set -euo pipefail                              # 三重安全保护：
# -e：任何命令失败立即退出（errexit）
# -u：引用未定义变量时报错（nounset），防止拼写错误导致静默空值
# -o pipefail：管道中任一命令失败则整条管道视为失败

PROJECT_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
# dirname "$0"：取脚本所在目录（scripts/dev/）
# ../../：往上回两级到项目根
# cd ... && pwd：解析成绝对路径并规范符号链接
BACKEND_DIR="${PROJECT_ROOT}/backend"          # 后端源码根目录，需要在里面找到 .venv 和运行 Python
ENV_FILE="${PROJECT_ROOT}/.env"                # 项目根目录下的 .env 文件（与 init.sh 创建的位置一致）

if [ ! -f "${ENV_FILE}" ]; then                # ! -f：文件不存在 或 不是普通文件
  echo "ERROR: .env file not found at ${ENV_FILE}"
  echo "Please run 'bash scripts/init.sh' first to create one."
  exit 1
fi

echo "==> Loading environment from ${ENV_FILE}"
set -a                                         # set -a：此后导出的所有变量自动 export
# 这样 source .env 里的每一行 KEY=VALUE 都会被正确地导出到当前 shell 的子进程
source "${ENV_FILE}"                           # 加载 .env 文件中的所有环境变量
set +a                                         # 关掉 set -a，避免后续自己定义的普通变量也被 export 出去

PYTHON="${PYTHON:-python3}"                    # 允许通过环境变量 PYTHON 覆盖默认解释器；未设置时用 python3


# ── 函数定义：resolve_dir ────────────────────────────────────────────────
# 把一个环境变量（可能是相对路径或绝对路径）解析成规范的绝对路径
resolve_dir() {
  local name="$1"                               # 环境变量名（如 AAP_USER_DATA_DIR）
  local default="$2"                            # 环境变量未设置时使用的默认值
  local value
  value="${!name:-}"                           # "${!name}"：间接展开——把 name 的值当成变量名去取它的值
  if [ -z "${value}" ]; then                   # 环境变量未设置 或 值为空 → 使用 default
    value="${default}"
  fi
  if [[ "${value}" = /* ]]; then               # [[ ... = /* ]]：Bash 内建字符串匹配，判断是否以 / 开头（即绝对路径）
    echo "${value}"                            # 绝对路径直接返回，不再拼接
  else
    value="${value#./}"                        # "${value#./}"：去掉开头的 "./" 前缀，避免出现 /path/./foo 这种不美观路径
    echo "${PROJECT_ROOT}/${value}"            # 拼接项目根 + 相对路径 → 规范化绝对路径
  fi
}

# ── 解析三个关键目录 ──────────────────────────────────────────────────
USER_DATA_DIR="$(resolve_dir AAP_USER_DATA_DIR "")"          # 用户数据目录（默认空字符串）
RUNTIME_DIR="$(resolve_dir AAP_RUNTIME_DIR "")"              # 运行时临时目录（默认空）
AAP_STATE_DIR="$(resolve_dir AAP_STATE_DIR "./docker/volumes")"  # 持久化状态根目录，默认 ./docker/volumes

# Docker Compose 约定：沙箱容器把这个路径 bind mount 到容器内 /app/user-data
EXPECTED_DOCKER_USER_DATA="${AAP_STATE_DIR}/aap/threads"
# 本地跑 API/Worker 时 AAP_USER_DATA_DIR 也应该指向同一个物理目录，
# 否则本地 API 写的文件，沙箱里运行的 Agent 代码看不到

echo "==> Resolved paths:"
echo "    AAP_USER_DATA_DIR  = ${USER_DATA_DIR}"
echo "    AAP_RUNTIME_DIR    = ${RUNTIME_DIR}"
echo "    AAP_STATE_DIR      = ${AAP_STATE_DIR}"
echo ""

# ── 路径一致性校验（仅当 USER_DATA_DIR 非空时执行）────────────────────
if [ -n "${USER_DATA_DIR}" ]; then
  REAL_USER_DATA="$(cd "${USER_DATA_DIR}" 2>/dev/null && pwd -P || echo "${USER_DATA_DIR}")"
  # pwd -P：解析符号链接，得到真实物理路径
  # 2>/dev/null 丢弃 cd 失败输出；|| echo ... 回退为原样输出（目录尚不存在时）
  REAL_EXPECTED="$(cd "${EXPECTED_DOCKER_USER_DATA}" 2>/dev/null && pwd -P || echo "${EXPECTED_DOCKER_USER_DATA}")"

  if [ "${REAL_USER_DATA}" != "${REAL_EXPECTED}" ]; then  # 真实路径不一致 → API/Worker 和沙箱对不上
    cat << WARN                                 # here-document 输出多行警告文本直到单独一行的 WARN
⚠️  WARNING: AAP_USER_DATA_DIR does not match the Docker Compose volume mount.

   API/Worker are using:
     ${USER_DATA_DIR}
   But sandbox-provisioner (in Docker) expects:
     ${EXPECTED_DOCKER_USER_DATA}

   If sandbox-provisioner is running (docker-compose up sandbox-provisioner),
   the API/Worker and Provisioner MUST share the same user-data directory,
   otherwise the Provisioner will fail with:
     "workdir_path must reference an existing directory without symlinks"

   Fix: change in .env:
     AAP_USER_DATA_DIR=${EXPECTED_DOCKER_USER_DATA}

WARN
  else
    echo "✅  AAP_USER_DATA_DIR matches the Docker volume mount — good."
  fi
fi

# ── 创建运行时目录 ─────────────────────────────────────────────────────
echo "==> Creating runtime directories..."
mkdir -p "${RUNTIME_DIR}" "${USER_DATA_DIR}"
# -p：路径不存在时递归创建，已存在时不报错
# 注意：如果这两个变量为空，mkdir -p "" 会报错——set -e 会让脚本退出，
# 这其实是一种保护，强制开发者显式设置 AAP_USER_DATA_DIR

# ── 确保 backend/.env 符号链接 ────────────────────────────────────────
BACKEND_ENV="${BACKEND_DIR}/.env"               # 目标符号链接位置：backend/.env
if [ ! -e "${BACKEND_ENV}" ] || [ "$(readlink "${BACKEND_ENV}" 2>/dev/null)" != "${ENV_FILE}" ]; then
  # [ ! -e ... ]：目标文件不存在（包括不存在 symlink 本身）
  # 或者目标存在但 readlink 解析出来的链接目标 ≠ 期望的 ENV_FILE → 需要重建
  echo "==> Linking backend/.env -> ${ENV_FILE}"
  ln -sf "${ENV_FILE}" "${BACKEND_ENV}"         # -s：创建符号链接；-f：强制覆盖已存在目标，保证幂等
else
  echo "==> backend/.env already linked correctly"
fi

# ── 预创建数据库中的用户工作目录 ──────────────────────────────────────
echo "==> Pre-creating workspace directories from database..."

if ! command -v "${PYTHON}" >/dev/null 2>&1; then  # 检查 Python 是否可用
  echo "ERROR: ${PYTHON} not found"
  exit 1
fi

PYTHON_SCRIPT="${BACKEND_DIR}/.venv/bin/python" # 优先使用 backend/.venv 里的虚拟环境 Python（保证依赖版本一致）
if [ ! -x "${PYTHON_SCRIPT}" ]; then             # .venv 还没建或 python 不可执行
  PYTHON_SCRIPT="${PYTHON}"                     # 退回到系统级 PYTHON
fi

(                                               # 圆括号创建子 shell：里面的 cd 不影响外层工作目录
  cd "${BACKEND_DIR}"
  set -a && source "${ENV_FILE}" && set +a && \  # 再导出一次环境变量（子 shell 不继承父进程修改过的 env）
  "${PYTHON_SCRIPT}" - << 'PYEOF'               # << 'PYEOF'：Python 代码通过 heredoc 内嵌执行；单引号让 Bash 不做变量展开
import os, sys, asyncio

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "package"))
# 把 backend/package 加到 Python 搜索路径最前面，因为业务包（aap.*）实际代码在 package/ 下

from aap.storage.postgres.manager import pg_manager
from aap.workspace.paths import ensure_user_workspace, ensure_bound_user_workdir

async def main():
    try:
        pg_manager.initialize()                 # 初始化连接池（不真正连接数据库，只是准备连接参数）
    except Exception as e:
        print(f"  [skip] Cannot connect to PostgreSQL: {e}")
        print("         Make sure PostgreSQL is running, then re-run this script.")
        return                                 # 初始化失败不致命（数据库没起），跳过目录预创建

    from sqlalchemy import text

    async with pg_manager.get_async_session_context() as session:  # 异步上下文管理器：自动管理 session 生命周期
        users_result = await session.execute(text("SELECT uid FROM users"))
        uids = [row[0] for row in users_result.fetchall()]        # fetchall() 返回 Row 列表，Row[0] 取第一列

        projects_result = await session.execute(text("SELECT uid, workdir_path FROM projects"))
        projects = projects_result.fetchall()

    if not uids and not projects:               # 空库：既没用户也没项目
        print("  [skip] No users or projects found in database.")
        print("         Run 'uv run python scripts/seed_initial_users.py' in backend/ first.")
        return

    created_users = set()
    created_workdirs = 0

    for uid in uids:                            # 预创建所有用户的 workspace
        if uid in created_users:
            continue                            # 防止重复创建
        ensure_user_workspace(uid)              # 创建 <AAP_USER_DATA_DIR>/<uid>/ 等约定目录
        created_users.add(uid)
        print(f"  [user]   workspace  -> uid={uid}")

    for uid, workdir_path in projects:          # 绑定项目 workdir
        if workdir_path is None:
            continue                            # workdir_path 为空的项目不需要处理
        if uid not in created_users:            # 项目引用的 uid 还没见过
            ensure_user_workspace(uid)          # 先确保它的基础 workspace 存在
            created_users.add(uid)
        ensure_bound_user_workdir(uid, workdir_path)  # 在用户 workspace 下绑定 workdir_path
        created_workdirs += 1
        print(f"  [project] {workdir_path}  -> uid={uid}")

    print(f"  Done: {len(created_users)} users, {created_workdirs} workdirs.")

asyncio.run(main())                             # 创建新事件循环并运行 main() 协程直到完成
PYEOF
)                                               # 子 shell 结束

echo ""
echo "==> Local dev environment is ready =="
echo ""
echo "Start services:"
echo "  1) PostgreSQL  (liteserver or docker-compose up postgres)"
echo "  2) Redis       (liteserver or docker-compose up redis)"
echo "  3) MinIO       (liteserver or docker-compose up minio)"
echo "  4) API         cd backend && source .venv/bin/activate && uvicorn server.main:app --host 0.0.0.0 --port 5050 --reload"
echo "  5) Worker      cd backend && source .venv/bin/activate && python -m arq server.worker_main.WorkerSettings"
echo "  6) Web         cd web && pnpm dev"
echo ""
echo "Or, to start everything via Docker Compose:"
echo "  make up"
```