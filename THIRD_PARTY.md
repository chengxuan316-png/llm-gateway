# 第三方材料与许可说明

[运行时依赖清单](DEPENDENCIES.md)记录了本地构建的 Spring Boot 应用包中各依赖的 Maven 许可信息。源码包不包含编译后的应用包、本地用量日志、数据库内容、服务日志或容器镜像。分发二进制文件前请核对相应许可声明。本说明不授予整个项目的再分发许可。

- **构建工具**。[Maven Wrapper](mvnw) 文件头包含 Apache 许可声明，分发时请予以保留。[构建配置](pom.xml)列出了构建、测试和运行时依赖。
- **数据库驱动**。MySQL Connector/J 的 POM 声明采用 GPLv2，并附带 Universal FOSS Exception 1.0。分发包含该驱动的应用之前，请核对[例外条款](https://oss.oracle.com/licenses/universal-foss-exception/)和驱动附带的 LICENSE 文件。该例外能否适用取决于具体的分发方式。
- **容器镜像**。[Compose 配置](docker-compose.yml)会单独拉取镜像。MySQL、Redis、Kafka、Grafana、Prometheus、Tempo 和 Nginx 各有分发条款。分享镜像前，请核对实际版本并保留所需的许可声明。
- **图表与截图**。压测图表和监控截图展示的是模拟负载的汇总数据。源码包不含厂商账单或逐请求日志。比较性能时请区分模拟负载与真实厂商服务的测量结果。
- **模型服务**。调用真实模型 API 需要相应的厂商账号。发送客户内容前，请核对服务条款、数据处理方式和使用限制。
