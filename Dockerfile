FROM gradle:8.14-jdk21 AS build
WORKDIR /src
COPY settings.gradle.kts .
COPY app/build.gradle.kts app/
RUN gradle --no-daemon -q :app:dependencies --configuration runtimeClasspath > /dev/null
COPY app/src app/src
RUN gradle --no-daemon -q :app:fatJar

FROM eclipse-temurin:21-jre
COPY --from=build /src/app/build/libs/app-all.jar /app.jar
ENTRYPOINT ["java", "-jar", "/app.jar"]
CMD ["stream"]
