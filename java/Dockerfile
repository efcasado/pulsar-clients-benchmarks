FROM maven:3.9-eclipse-temurin-21 AS build
ARG PULSAR_JAVA=5.0.2
WORKDIR /app
COPY pom.xml ./
RUN mvn -q dependency:copy-dependencies -DoutputDirectory=lib -Dpulsar.version=$PULSAR_JAVA
COPY Benchmark.java ./
RUN javac -cp 'lib/*' -d classes Benchmark.java

FROM eclipse-temurin:21-jre
COPY --from=build /app /app
ENTRYPOINT ["java", "-cp", "/app/classes:/app/lib/*", "Benchmark"]
