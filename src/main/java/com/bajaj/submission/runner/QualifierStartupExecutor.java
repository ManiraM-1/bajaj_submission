package com.bce9641.submission.runner;

import java.util.Map;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.HttpStatusCode;
import reactor.core.publisher.Mono;

@Component
public class QualifierStartupExecutor implements CommandLineRunner {
    @Autowired
    private WebClient webClient;

    private static final String MY_NAME = "Maniram";
    private static final String MY_REG_NO = "22BCE9641";
    private static final String MY_EMAIL = "maniram24crt@gmail.com";

    private static final String FINAL_SQL_QUERY =
            "WITH FilteredPayments AS (SELECT EMP_ID, AMOUNT FROM PAYMENTS WHERE STRFTIME('%d', PAYMENT_TIME) <> '01'), EmployeeMaxSalary AS (SELECT EMP_ID, SUM(AMOUNT) AS TOTAL_SALARY FROM FilteredPayments GROUP BY EMP_ID), RankedEmployees AS (SELECT E.EMP_ID, E.FIRST_NAME, E.LAST_NAME, E.DOB, D.DEPARTMENT_NAME, EMS.TOTAL_SALARY, ROW_NUMBER() OVER (PARTITION BY D.DEPARTMENT_ID ORDER BY EMS.TOTAL_SALARY DESC) as rn FROM EMPLOYEE E JOIN DEPARTMENT D ON E.DEPARTMENT = D.DEPARTMENT_ID JOIN EmployeeMaxSalary EMS ON E.EMP_ID = EMS.EMP_ID) SELECT DEPARTMENT_NAME, TOTAL_SALARY AS SALARY, FIRST_NAME || ' ' || LAST_NAME AS EMPLOYEE_NAME, STRFTIME('%Y', 'now') - STRFTIME('%Y', DOB) - (STRFTIME('%m-%d', 'now') < STRFTIME('%m-%d', DOB)) AS AGE FROM RankedEmployees WHERE rn = 1;";

    @Override
    public void run(String... args) throws Exception {
        System.out.println("--- Starting Qualifier Submission for " + MY_REG_NO + " ---");

        String accessToken = generateAuthToken().block();

        if (accessToken == null) {
            System.err.println("Failed to retrieve Access Token. Aborting...");
            return;
        }

        submitFinalQuery(accessToken).block();
    }

    private Mono<String> generateAuthToken() {
        String generateUrl = "https://bfhldevapigw.healthrx.co.in/hiring/generateWebhook/JAVA";

        Map<String, String> requestBody = Map.of(
                "name", MY_NAME,
                "regNo", MY_REG_NO,
                "email", MY_EMAIL
        );

        return webClient.post()
                .uri(generateUrl)
                .bodyValue(requestBody)
                .retrieve()
                .bodyToMono(Map.class)
                .map(responseMap -> {
                    String token = (String) responseMap.get("accessToken");

                    if (token != null) {
                        token = token.trim();
                    }

                    System.out.println("✅ Token Generated Successfully.");
                    return token;
                })
                .onErrorResume(e -> {
                    System.err.println("Error during Webhook generation: " + e.getMessage());
                    return Mono.empty();
                });
    }

    private Mono<Void> submitFinalQuery(String accessToken) {
        String submissionUrl = "https://bfhldevapigw.healthrx.co.in/hiring/testWebhook/JAVA";

        Map<String, String> submissionBody = Map.of("finalQuery", FINAL_SQL_QUERY);

        String authHeaderValue = String.format("Bearer %s", accessToken);

        System.out.println("DEBUG: Sending Auth Header: " + authHeaderValue.substring(0, 20) + "...");

        return webClient.post()
                .uri(submissionUrl)
                .header(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)

                .header(HttpHeaders.AUTHORIZATION, authHeaderValue)
                .bodyValue(submissionBody)
                .retrieve()

                .onStatus(HttpStatusCode::isError, clientResponse ->
                        Mono.error(new RuntimeException("Submission failed with status: " + clientResponse.statusCode()))
                )
                .bodyToMono(String.class)
                .doOnNext(responseBody -> {
                    System.out.println("\n Submission Response ");
                    System.out.println("Body: " + responseBody);
                    System.out.println("SUBMISSION COMPLETED!");
                })
                .then();
    }
}