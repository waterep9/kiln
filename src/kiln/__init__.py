"""Kiln：持续集成构建流水线平台。

域模型一句话：`pipeline（不可变版本化 DAG） → run（trigger 产生） → job（DAG 节点）`
由 `runner（拉取式执行器，租约 + fence 围栏）` 领取执行；缓存与产物走内容寻址存储。
"""

__version__ = "1.0.0"
