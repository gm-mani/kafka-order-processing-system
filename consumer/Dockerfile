FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build

COPY pom.xml .
COPY order-events/pom.xml order-events/
COPY producer/pom.xml producer/
COPY consumer/pom.xml consumer/

COPY order-events/src order-events/src
COPY consumer/src consumer/src

RUN --mount=type=cache,target=/root/.m2 mvn -B -ntp -pl consumer -am -DskipTests package

FROM eclipse-temurin:21-jre
WORKDIR /app

RUN groupadd --system app && useradd --system --gid app app

COPY --from=build /build/consumer/target/consumer-*.jar /app/app.jar

ENV TZ=Asia/Kolkata JAVA_TOOL_OPTIONS="-Duser.timezone=Asia/Kolkata -XX:MaxRAMPercentage=75"

USER app
EXPOSE 8082
ENTRYPOINT ["java", "-jar", "/app/app.jar"]