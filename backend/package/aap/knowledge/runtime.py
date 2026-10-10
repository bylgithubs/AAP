"""知识库运行时单例。

程序启动时执行，干了两件事：
  1. 把 MilvusKB / DifyKB / NotionKB 三种 executor 注册到工厂里
  2. 创建全局唯一的 KnowledgeBaseManager 单例

这个文件在整个进程生命周期里只被 import 一次。
Manager 初始化完成后，所有业务请求都会通过它路由到正确的 executor。
"""

import os

from aap.config import get_runtime_dir
from aap.config.runtime import knowledge_capability_enabled
from aap.knowledge.factory import KnowledgeBaseFactory
from aap.knowledge.implementations.dify import DifyKB
from aap.knowledge.implementations.milvus import MilvusKB
from aap.knowledge.implementations.notion import NotionKB
from aap.knowledge.manager import KnowledgeBaseManager

# MilvusKB 是可选功能（需要 embedding 模型和 Milvus 服务），由配置决定是否启用
if knowledge_capability_enabled():
    KnowledgeBaseFactory.register(MilvusKB)   # kb_type="milvus" → Milvus executor
KnowledgeBaseFactory.register(DifyKB)          # kb_type="dify" → 只读连接器
KnowledgeBaseFactory.register(NotionKB)        # kb_type="notion" → 只读连接器

# 创建全局唯一的 Manager 单例
# 注意：Manager 这里只做创建，真正的 executor 池初始化在 manager.initialize() 里完成
knowledge_base = KnowledgeBaseManager(os.path.join(get_runtime_dir(), "knowledge_base_data"))