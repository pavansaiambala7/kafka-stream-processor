# One Dockerfile for every Spring Boot service:
#   docker build --build-arg SERVICE=order-service -f services/Dockerfile services
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build
# Download dependencies first so code changes don't re-download them.
COPY pom.xml .
COPY common/pom.xml common/
COPY order-service/pom.xml order-service/
COPY inventory-service/pom.xml inventory-service/
COPY payment-service/pom.xml payment-service/
COPY fraud-service/pom.xml fraud-service/
RUN --mount=type=cache,target=/root/.m2 mvn -B -q dependency:go-offline -DexcludeArtifactIds=common || true
COPY . .
ARG SERVICE
RUN --mount=type=cache,target=/root/.m2 mvn -B -q -pl ${SERVICE} -am package -DskipTests \
    && cp ${SERVICE}/target/app.jar /app.jar

FROM eclipse-temurin:21-jre
RUN useradd --system app
USER app
COPY --from=build /app.jar /app.jar
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app.jar"]
