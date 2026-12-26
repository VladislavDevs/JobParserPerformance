package org.example.entity;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.Setter;

import java.time.LocalDateTime;

@Entity
@Table(name = "vacancy", indexes = {
        @Index(name = "idx_vacancy_external_id", columnList = "external_id", unique = true),
        @Index(name = "idx_vacancy_created_at", columnList = "created_at"),
        @Index(name = "idx_vacancy_city", columnList = "city")
})
@Getter
@Setter
public class Vacancy {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "external_id", nullable = false, unique = true)
    private String externalId;

    @Column(length = 500)
    private String title;

    @Column(length = 300)
    private String company;

    @Column(length = 200)
    private String salary;

    @Column(length = 200)
    private String city;

    @Column(name = "date_posted")
    private String datePosted;

    @Column(length = 2000)
    private String requirements;

    @Column(name = "created_at")
    private LocalDateTime createdAt = LocalDateTime.now();
}