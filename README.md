# Kafka Pilot

Kafka Pilot 是一个面向 macOS 的轻量 Kafka 客户端，目标是用更低的内存占用，提供连接管理、Topic 浏览、消息预览和消息发送能力。

## 技术栈

- 桌面壳层：Tauri 2
- 前端：Svelte 5 + Vite
- 后端：Rust + `rdkafka`
- 本地存储：SQLite
- 密钥存储：macOS Keychain

## 项目结构

- `ui/`：Svelte 前端
- `src-tauri/`：Tauri 2 壳层与 Rust 后端
- `docs/`：产品与架构设计文档
- `scripts/`：开发辅助脚本
- `README.md`：项目说明

## 功能

- 本地保存和管理连接
- 连接测试与只读状态切换
- Cluster 概览
- Topic 分页浏览与搜索
- 按分区分页浏览消息，支持当前页过滤、时间排序和预览
- 发送消息到指定 Topic 和分区
- Rust 后端接入真实 `rdkafka`
- SQLite 持久化连接元数据
- macOS Keychain 存储 SASL 密码

## 环境要求

- Node.js 20+
- npm
- Rust stable
- macOS 开发环境

## 安装

安装前端依赖：

```bash
npm install
```

准备 Rust 依赖：

```bash
cd src-tauri
cargo fetch
```

## 开发

启动桌面开发模式：

```bash
npm run dev
```

启动前端独立开发服务器：

```bash
npm run dev:web
```

前端独立开发服务器仅用于 UI 编译和布局预览，不提供 Kafka 数据能力；连接管理、Topic 浏览、消息读取和发送需要通过 Tauri 桌面模式调用 Rust 后端。

## 验证

检查 Svelte / TypeScript：

```bash
npm --prefix ui run check
```

构建前端：

```bash
npm run build:web
```

## 构建

构建前端资源：

```bash
npm run build:web
```

构建桌面应用：

```bash
npm run build
```

仅构建 App bundle：

```bash
npm run build:app
```

## Git 入库建议

建议提交源码、配置、锁文件和文档：

- `README.md`
- `.gitignore`
- `package.json`
- `package-lock.json`
- `ui/`
- `src-tauri/`
- `docs/`
- `scripts/`

不要提交依赖、构建产物和本地状态文件，例如 `node_modules/`、`ui/dist/`、`src-tauri/target/`、`.DS_Store`、本地 `.env`、SQLite 数据库和打包产物。

## 说明

当前前端在桌面环境下会调用 Tauri 后端，不再内置 mock 数据。消息浏览默认读取所选 Topic 的最新窗口，可在工具栏切换分区；切换 Topic 或分区时会重置消息分页游标，避免跨分区复用 offset。
