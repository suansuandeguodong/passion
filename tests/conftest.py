# -*- coding: utf-8 -*-
"""
pytest 全局 fixture：构造 K 线、mock broker 等测试基础设施。

所有测试从这里 import，保证路径正确 + 数据口径统一。
"""
import sys
from pathlib import Path

# 把项目根目录加入 sys.path，保证 `src.xxx` 可导入
ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
