package com.orderprocessing.order.auth;
import jakarta.persistence.*; import java.time.Instant;
@Entity @Table(name="user_accounts", uniqueConstraints=@UniqueConstraint(name="uk_user_accounts_username",columnNames="username"))
public class UserAccount {
 @Id @GeneratedValue(strategy=GenerationType.IDENTITY) private Long id;
 @Column(nullable=false,length=64) private String username;
 @Column(name="password_hash",nullable=false,length=100) private String passwordHash;
 @Enumerated(EnumType.STRING) @Column(nullable=false,length=20) private UserRole role=UserRole.CUSTOMER;
 @Column(name="created_at",nullable=false) private Instant createdAt=Instant.now();
 protected UserAccount(){} public UserAccount(String u,String p,UserRole r){username=u;passwordHash=p;role=r;createdAt=Instant.now();}
 public Long getId(){return id;} public String getUsername(){return username;} public String getPasswordHash(){return passwordHash;} public UserRole getRole(){return role;} public Instant getCreatedAt(){return createdAt;}
}
