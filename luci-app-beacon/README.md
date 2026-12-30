# luci-app-beacon

Beacon 的 OpenWrt / ImmortalWrt LuCI 插件版本跟随 Beacon 0.8.43。

- LuCI「服务」菜单 → Beacon 设置页：启用开关、端口（默认 3031）、运行状态、打开面板
- 面板也可直接 IP:3031 打开
- 数据目录 `/etc/beacon/data`（内部存储，30 天数据很小；与 OpenClash 放 /etc 的惯例一致）
- 控制器地址/密钥仍在 Beacon 面板自己的设置里填
- 依赖 python3 + python3-sqlite3，架构 all
- 程序文件单一来源：Makefile 构建时从仓库 `app/` 复制，本目录不维护第二份

## 安装

把 ipk 上传路由器后：`opkg install luci-app-beacon_0.8.43-3_all.ipk`
或 LuCI「系统 → 软件包 → 上传软件包」。

安装前先在 LuCI 软件包页点「更新列表」，否则 python3 依赖可能找不到。
