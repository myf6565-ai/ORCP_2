# 文档总览

本目录按角色组织文档，便于不同人员快速找到需要的内容。

## 按角色导航

| 角色 | 关注点 | 入口 |
|------|--------|------|
| 项目经理 / 架构师 | 系统全貌、链路、容量、风险 | [系统说明](system-overview.md) · [架构图](architecture.md) · [数据流图](data-flow.md) |
| 开发工程师（新人） | 环境、规范、扩展 ODS / ADS | [开发指引](developer-guide.md) |
| 部署 / 实施工程师 | 一次性部署步骤、环境配置 | [部署手册](deployment-guide.md) |
| 运维工程师 | 日常运行、告警、运维操作 | [运维手册](operations-manual.md) |
| 一线值班 / SRE | 现场问题快速诊断 | [故障排查手册](troubleshooting.md) |

## 其它入口

- 项目根目录 [`README.md`](../README.md)：快速上手、命令速查
- [`AGENTS.md`](../AGENTS.md)：贡献者硬性约束
- [`ORCP_IMPLEMENTATION.md`](../../ORCP_IMPLEMENTATION.md)：实施总规范

## 阅读建议

第一次接手项目，建议按下面顺序读：

1. [系统说明](system-overview.md) — 了解干什么、有几条链路、用了什么。
2. [架构图](architecture.md) + [数据流图](data-flow.md) — 把脑子里的图建起来。
3. 选一份角色文档深入阅读：
   - 写代码 → [开发指引](developer-guide.md)
   - 上线交付 → [部署手册](deployment-guide.md)
   - 值班保障 → [运维手册](operations-manual.md) + [故障排查手册](troubleshooting.md)
