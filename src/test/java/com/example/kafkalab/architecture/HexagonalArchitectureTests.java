package com.example.kafkalab.architecture;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;
import jakarta.persistence.Entity;
import org.springframework.data.repository.Repository;

import static com.tngtech.archunit.library.Architectures.layeredArchitecture;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

/**
 * Hexagonal (ports and adapters) sınırlarını derleme sonrası doğrular.
 *
 * <p>Mimari kural yalnızca dokümanda dururken sessizce aşınır. Bu testler
 * kuralı çalıştırılabilir hâle getirir: yanlış yöne bir import eklendiğinde
 * build kırılır.
 *
 * <p>Kurallar {@code CLAUDE.md} dosyasındaki proje kurallarının karşılığıdır.
 */
@AnalyzeClasses(
        packages = "com.example.kafkalab",
        importOptions = ImportOption.DoNotIncludeTests.class
)
class HexagonalArchitectureTests {

    private static final String DOMAIN = "com.example.kafkalab.domain..";
    private static final String APPLICATION = "com.example.kafkalab.application..";
    private static final String ADAPTER = "com.example.kafkalab.adapter..";
    private static final String CONFIGURATION = "com.example.kafkalab.configuration..";
    private static final String PERSISTENCE_ADAPTER =
            "com.example.kafkalab.adapter.out.persistence..";

    /**
     * Bağımlılıklar yalnızca içeri doğru akar: adapter -> application -> domain.
     */
    @ArchTest
    static final ArchRule katmanlarYalnizcaIceriDoguruBakar =
            layeredArchitecture()
                    .consideringOnlyDependenciesInLayers()

                    .layer("Domain").definedBy(DOMAIN)
                    .layer("Application").definedBy(APPLICATION)
                    .layer("Adapter").definedBy(ADAPTER)
                    .layer("Configuration").definedBy(CONFIGURATION)

                    .whereLayer("Configuration").mayNotBeAccessedByAnyLayer()
                    .whereLayer("Adapter").mayOnlyBeAccessedByLayers("Configuration")
                    .whereLayer("Application").mayOnlyBeAccessedByLayers("Adapter", "Configuration");

    /**
     * Domain saf Java'dır: Spring, Kafka ya da Jackson tanımaz. Rich domain'in
     * kuralı burada durabilmesinin ve broker olmadan test edilebilmesinin
     * şartı budur.
     */
    @ArchTest
    static final ArchRule domainFrameworkTanimaz =
            noClasses()
                    .that().resideInAPackage(DOMAIN)
                    .should().dependOnClassesThat().resideInAnyPackage(
                            "org.springframework..",
                            "org.apache.kafka..",
                            "com.fasterxml.jackson..",
                            "tools.jackson..",
                            "jakarta..",
                            "javax.."
                    )
                    .because("domain modeli framework'ten bağımsız kalmalı");

    /**
     * Uygulama katmanı taşıma teknolojisini ve kalıcılık teknolojisini
     * bilmez; Kafka, HTTP ve JPA yalnızca adapter'larda geçer.
     *
     * <p>{@code org.springframework.transaction} bilerek listede değildir:
     * transaction sınırını use case çizer.
     */
    @ArchTest
    static final ArchRule uygulamaKatmaniTasimaTeknolojisiniBilmez =
            noClasses()
                    .that().resideInAPackage(APPLICATION)
                    .should().dependOnClassesThat().resideInAnyPackage(
                            "org.apache.kafka..",
                            "org.springframework.kafka..",
                            "org.springframework.web..",
                            "org.springframework.http..",
                            "org.springframework.data..",
                            "com.fasterxml.jackson..",
                            "tools.jackson..",
                            "jakarta.persistence.."
                    )
                    .because("use case'ler Kafka, HTTP ya da JPA'ya "
                            + "bağlanmamalı");

    /**
     * JPA entity'si domain modeli değildir; şemanın biçimini taşır.
     * Yeri tek bir adapter paketidir, çeviri de orada yapılır (Ders 9).
     */
    @ArchTest
    static final ArchRule jpaEntityleriYalnizcaPersistenceAdapterindaDurur =
            classes()
                    .that().areAnnotatedWith(Entity.class)
                    .should().resideInAPackage(PERSISTENCE_ADAPTER)
                    .because("entity ile domain modeli aynı sınıf olmamalı");

    /**
     * Spring Data repository'leri de adapter'da kalır; uygulama katmanı
     * yalnızca {@code ...Port} arayüzlerini görür.
     */
    @ArchTest
    static final ArchRule springDataRepositoryleriAdapterdaDurur =
            classes()
                    .that().areAssignableTo(Repository.class)
                    .should().resideInAPackage(PERSISTENCE_ADAPTER)
                    .because("kalıcılık teknolojisi porta sızmamalı");

    /**
     * Giriş ve çıkış adapter'ları birbirini çağırmaz; ortak nokta portlardır.
     */
    @ArchTest
    static final ArchRule girisAdaptorleriCikisAdaptorleriniCagirmaz =
            noClasses()
                    .that().resideInAPackage("com.example.kafkalab.adapter.in..")
                    .should().dependOnClassesThat()
                    .resideInAPackage("com.example.kafkalab.adapter.out..")
                    .because("adapter'lar birbirine değil porta bağlanır");

    @ArchTest
    static final ArchRule cikisAdaptorleriGirisAdaptorleriniCagirmaz =
            noClasses()
                    .that().resideInAPackage("com.example.kafkalab.adapter.out..")
                    .should().dependOnClassesThat()
                    .resideInAPackage("com.example.kafkalab.adapter.in..")
                    .because("adapter'lar birbirine değil porta bağlanır");

    /**
     * Portlar sözleşmedir; implementasyon değil.
     */
    @ArchTest
    static final ArchRule portlarArayuzdur =
            classes()
                    .that().resideInAPackage("com.example.kafkalab.application.port..")
                    .and().haveSimpleNameEndingWith("Port")
                    .or().haveSimpleNameEndingWith("UseCase")
                    .should().beInterfaces();
}
