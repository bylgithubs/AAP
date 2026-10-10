from typing import Any

from aap.knowledge.base import KnowledgeBase


class ReadOnlyConnectors(KnowledgeBase):
    """只读外部检索连接器基类。

    这是 Milvus executor 的"阉割版"。核心区别：
      - Milvus：有完整的 上传 → 解析 → 索引 → 查询 四步流水线
      - 只读连接器：只保留 查询 这一步，所有写操作直接抛 ValueError

    适用场景：Dify 外部知识库连接器、Notion 外部知识库连接器。
    不创建任何本地存储（不建 Milvus Collection、不写 MinIO 文件、不写 chunks 表），
    只在 PostgreSQL 里存一份外部连接配置（API key、endpoint 等）。

    所有覆写的写方法都是 raise self._readonly_error()，
    只有子类（DifyKB / NotionKB）需要覆写 aquery() 去调外部 API。
    """

    # Milvus=True, 这里=False —— 外部连接器不需要本地 embedding 模型
    requires_embedding_model = False
    # Milvus=True, 这里=False —— 不支持上传 / 解析 / 索引
    supports_documents = False
    apply_chunk_defaults = False

    @staticmethod
    def _readonly_error() -> ValueError:
        # 统一的只读错误消息，所有写方法都抛这个
        return ValueError("只读检索连接器不支持该操作")

    # ---- 底层实例：什么都不创建（不建 Milvus Collection、不连外部服务）----
    async def _create_kb_instance(self, kb_id: str, embedding_model_spec: str | None) -> Any:
        del kb_id, embedding_model_spec
        return None

    async def _initialize_kb_instance(self, instance: Any) -> None:
        del instance
        return None

    # ---- 所有写操作：直接抛只读错误 ----

    async def add_file_record(   # 上传阶段 → 不支持
        self,
        kb_id: str,
        item: str,
        params: dict | None = None,
        operator_id: str | None = None,
        *,
        additional_params: dict[str, Any],
    ) -> dict:
        del kb_id, item, params, operator_id, additional_params
        raise self._readonly_error()

    async def parse_file(        # 解析阶段 → 不支持
        self,
        kb_id: str,
        file_id: str,
        operator_id: str | None = None,
        *,
        additional_params: dict[str, Any],
    ) -> dict:
        del kb_id, file_id, operator_id, additional_params
        raise self._readonly_error()

    async def update_file_params(
        self,
        kb_id: str,
        file_id: str,
        params: dict,
        operator_id: str | None = None,
        *,
        additional_params: dict[str, Any],
    ) -> None:
        del kb_id, file_id, params, operator_id, additional_params
        raise self._readonly_error()

    async def create_folder(
        self,
        kb_id: str,
        folder_name: str,
        parent_id: str | None = None,
        operator_id: str | None = None,
    ) -> dict:
        raise self._readonly_error()

    async def move_file(self, kb_id: str, file_id: str, new_parent_id: str | None) -> dict:
        raise self._readonly_error()

    async def rename_folder(self, kb_id: str, folder_id: str, folder_name: str) -> dict:
        raise self._readonly_error()

    async def delete_folder(self, kb_id: str, folder_id: str) -> None:
        raise self._readonly_error()

    async def index_file(
        self,
        kb_id: str,
        file_id: str,
        operator_id: str | None = None,
        params: dict | None = None,
        *,
        embedding_model_spec: str | None,
        additional_params: dict[str, Any],
    ) -> dict:
        del kb_id, file_id, operator_id, params, embedding_model_spec, additional_params
        raise self._readonly_error()

    async def update_content(
        self,
        kb_id: str,
        file_ids: list[str],
        params: dict | None = None,
        *,
        embedding_model_spec: str | None,
        additional_params: dict[str, Any],
    ) -> list[dict]:
        del kb_id, file_ids, params, embedding_model_spec, additional_params
        raise self._readonly_error()

    async def delete_file(self, kb_id: str, file_id: str) -> None:
        raise self._readonly_error()

    async def get_file_basic_info(self, kb_id: str, file_id: str) -> dict:
        raise self._readonly_error()

    async def get_file_content(self, kb_id: str, file_id: str) -> dict:
        raise self._readonly_error()

    async def open_file_content(self, kb_id: str, file_id: str, offset: int = 0, limit: int = 800) -> dict:
        del offset, limit
        raise self._readonly_error()

    async def find_file_content(
        self,
        kb_id: str,
        file_id: str,
        patterns: list[str],
        *,
        use_regex: bool = False,
        case_sensitive: bool = False,
        max_windows: int = 5,
        window_size: int = 80,
    ) -> dict:
        del kb_id, file_id, patterns, use_regex, case_sensitive, max_windows, window_size
        raise self._readonly_error()

    async def get_file_info(self, kb_id: str, file_id: str) -> dict:
        raise self._readonly_error()

    async def list_file_tree(
        self,
        kb_id: str,
        parent_id: str | None = None,
        recursive: bool = False,
        files_only: bool = False,
    ) -> dict:
        del kb_id, parent_id, recursive, files_only
        raise ValueError("只读检索连接器不支持文件树预览")

    async def get_file_download(self, kb_id: str, file_id: str, variant: str = "original") -> dict:
        del kb_id, file_id, variant
        raise ValueError("只读检索连接器不支持文件下载")