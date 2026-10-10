from aap.knowledge.base import KBNotFoundError, KnowledgeBase
from aap.utils import logger


class KnowledgeBaseFactory:
    """知识库工厂类，负责创建不同类型的知识库实例。

    原理：每个 executor 类都有一个类属性 kb_type（字符串），
    register() 把 {kb_type: 类} 存进 _kb_types 字典，
    create() 按 kb_type 取出类并实例化。
    """

    # 注册表：{"milvus": MilvusKB, "dify": DifyKB, "notion": NotionKB}
    _kb_types: dict[str, type[KnowledgeBase]] = {}

    @classmethod
    def register(cls, kb_class: type[KnowledgeBase]):
        """
        注册知识库类型。

        校验：必须是 KnowledgeBase 的子类，必须定义了 kb_type 类属性。
        注册时机：程序启动时 runtime.py 会调用。

        Args:
            kb_class: 知识库类（必须有 kb_type 类属性）
        """
        if not issubclass(kb_class, KnowledgeBase):
            raise ValueError("Knowledge base class must inherit from KnowledgeBase")
        if not kb_class.kb_type:
            raise ValueError("Knowledge base class must define kb_type")

        cls._kb_types[kb_class.kb_type] = kb_class

    @classmethod
    def create(cls, kb_type: str, work_dir: str, **kwargs) -> KnowledgeBase:
        """
        按 kb_type 字符串查找类 → 实例化。

        这是一个极其简单的"字典查找 + 实例化"工厂。
        Manager 调 _get_or_create_kb_instance() 时最终会走到这里。

        Args:
            kb_type: 知识库类型字符串（如 "milvus" / "dify" / "notion"）
            work_dir: 工作目录（每种类型的数据目录）
            **kwargs: 其他初始化参数

        Returns:
            知识库 executor 实例

        Raises:
            KBNotFoundError: 未知的知识库类型（未注册过）
        """
        if kb_type not in cls._kb_types:
            available_types = list(cls._kb_types.keys())
            raise KBNotFoundError(f"Unknown knowledge base type: {kb_type}. Available types: {available_types}")

        kb_class = cls._kb_types[kb_type]

        try:
            # 实例化——构造函数里只做属性初始化，不连接任何底层存储
            instance = kb_class(work_dir, **kwargs)
            logger.info(f"Created {kb_type} knowledge base instance at {work_dir}")
            return instance
        except Exception as e:
            logger.error(f"Failed to create {kb_type} knowledge base: {e}")
            raise

    @classmethod
    def get_available_types(cls) -> dict[str, dict]:
        """
        获取所有可用的知识库类型

        Returns:
            知识库类型信息字典
        """
        result = {}
        for kb_type, kb_class in cls._kb_types.items():
            result[kb_type] = {
                "name": kb_class.name,
                "description": kb_class.description,
                "requires_embedding_model": kb_class.requires_embedding_model,
                "supports_documents": kb_class.supports_documents,
                "create_params": kb_class.get_create_params_config(),
            }
        return result

    @classmethod
    def get_kb_class(cls, kb_type: str) -> type[KnowledgeBase]:
        """
        获取指定类型的知识库类。

        Args:
            kb_type: 知识库类型

        Returns:
            知识库类
        """
        if kb_type not in cls._kb_types:
            available_types = list(cls._kb_types.keys())
            raise KBNotFoundError(f"Unknown knowledge base type: {kb_type}. Available types: {available_types}")
        return cls._kb_types[kb_type]

    @classmethod
    def is_type_supported(cls, kb_type: str) -> bool:
        """
        检查是否支持指定的知识库类型

        Args:
            kb_type: 知识库类型

        Returns:
            是否支持
        """
        return kb_type in cls._kb_types