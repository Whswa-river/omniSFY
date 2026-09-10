# OmniToolbox.TreeHouseOnline

Omni Toolbox 在线模块仓库。

## 在 Omni 中添加

在“插件设置 → 在线模块”中填写本仓库地址：

```text
https://github.com/Whswa-river/omniSFY
```

Omni 读取默认分支根目录的 `TreeHouseModules.json`，自动下载并安装清单中的模块。
首次安装后模块默认关闭，在“树树妙妙屋 → 在线”中手动启用。

## 模块

### 众包史官（MagicPotTimer）

依赖众包网及本地数据进行 CD 记录及播报，支持一键喊话报时。覆盖新月岛、优雷卡、天佑女王。

指令（均为 `/omni` 子命令）：

| 指令 | 功能 |
| --- | --- |
| `/omni sg` | 开关悬浮窗 |
| `/omni sgce` | 新月岛播报 CE；优雷卡 / 天佑女王播报 NM |
| `/omni sggz` | 仅在新月岛南北征之章播报魔法罐预测 |

## 仓库结构

```text
OmniToolbox.TreeHouseOnline/
  Modules/
    MagicPotTimer.cs
  README.md
  TreeHouseModules.json
```

## 发布模块

1. 修改 `Modules/MagicPotTimer.cs`，并确认可通过编译检查。
2. 用 PowerShell 计算该文件 SHA256：

   ```powershell
   (Get-FileHash -LiteralPath '.\Modules\MagicPotTimer.cs' -Algorithm SHA256).Hash
   # 或核验远端：https://raw.githubusercontent.com/Whswa-river/omniSFY/main/Modules/MagicPotTimer.cs
   ```

3. 提高 `TreeHouseModules.json` 中的 `Version`，并把上一步的哈希写入 `Sha256`。
4. 提交并推送模块文件和清单。
5. 在 Omni 中刷新仓库，验证下载、加载和配置保存。

只改 `Sha256` 不提高 `Version` 不会触发更新。
如校验失败，请下载 `File` 指向的原始文件重新计算（`.gitattributes` 已固定为 LF，避免换行符差异）。
