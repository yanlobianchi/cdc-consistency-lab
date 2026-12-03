FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY app/pom.xml .
RUN mvn -q dependency:go-offline
COPY app/src src
RUN mvn -q -DskipTests package

FROM eclipse-temurin:21-jre
COPY --from=build /src/target/app.jar /app.jar
ENTRYPOINT ["java", "-jar", "/app.jar"]
CMD ["stream"]
