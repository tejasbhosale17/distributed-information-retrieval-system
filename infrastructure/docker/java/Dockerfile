FROM maven:3.9.9-eclipse-temurin-21@sha256:3a4ab3276a087bf276f79cae96b1af04f53731bec53fb2e651aca79e4b10211e AS build
ARG MODULE
WORKDIR /workspace
COPY . .
RUN case "$MODULE" in platform-api|indexing-service|search-service) ;; *) exit 1 ;; esac \
    && mvn -B -ntp -pl "services/${MODULE}" -am package -DskipTests \
    && if [ "$MODULE" = indexing-service ]; then suffix=-exec; else suffix=; fi \
    && cp "services/${MODULE}/target/${MODULE}-0.1.0-SNAPSHOT${suffix}.jar" /workspace/app.jar

FROM eclipse-temurin:21-jre@sha256:29a28010cbba870b62ada5c495c258393aef8476c9ba886059de4901024bbd6b
WORKDIR /app
COPY --from=build /workspace/app.jar /app/app.jar
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
