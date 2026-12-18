# 网关镜像：先在构建阶段打包，运行阶段只带 JRE 和 jar
FROM eclipse-temurin:21-jdk AS build
WORKDIR /src
COPY .mvn .mvn
COPY mvnw pom.xml ./
RUN ./mvnw -B -q dependency:go-offline
COPY src src
RUN ./mvnw -B -q package -DskipTests

FROM eclipse-temurin:21-jre
WORKDIR /app
RUN useradd --system --uid 10001 gateway && mkdir -p /app/data && chown gateway /app/data
COPY --from=build /src/target/llm-gateway-*.jar app.jar
USER gateway
# 本地日志（计费记录的预写日志）在 /app/data 下：生产环境要挂持久卷，每个实例一个
VOLUME /app/data
ENV SERVER_ADDRESS=0.0.0.0
EXPOSE 8080
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/app.jar"]
