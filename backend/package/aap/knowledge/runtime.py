"""知识库运行时单例。"""

import os

from aap.config import get_runtime_dir
from aap.config.runtime import knowledge_capability_enabled
from aap.knowledge.factory import KnowledgeBaseFactory
from aap.knowledge.implementations.dify import DifyKB
from aap.knowledge.implementations.milvus import MilvusKB
from aap.knowledge.implementations.notion import NotionKB
from aap.knowledge.manager import KnowledgeBaseManager

if knowledge_capability_enabled():
    KnowledgeBaseFactory.register(MilvusKB)
KnowledgeBaseFactory.register(DifyKB)
KnowledgeBaseFactory.register(NotionKB)

knowledge_base = KnowledgeBaseManager(os.path.join(get_runtime_dir(), "knowledge_base_data"))
