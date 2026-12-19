package com.orderprocessing.order.auth;
import io.swagger.v3.oas.annotations.Operation; import io.swagger.v3.oas.annotations.tags.Tag; import jakarta.validation.Valid; import jakarta.validation.constraints.NotBlank; import jakarta.validation.constraints.Size; import org.springframework.http.HttpStatus; import org.springframework.http.ResponseEntity; import org.springframework.web.bind.annotation.*;
@RestController @RequestMapping("/auth") @Tag(name="Authentication") public class AuthController {private final AuthService service;public AuthController(AuthService s){service=s;}
 @PostMapping("/register") @Operation(summary="Register a customer account") public ResponseEntity<Void> register(@Valid @RequestBody Credentials c){service.registerCustomer(c.username(),c.password());return ResponseEntity.status(HttpStatus.CREATED).build();}
 @PostMapping("/token") @Operation(summary="Exchange credentials for a JWT") public AuthService.TokenResponse token(@Valid @RequestBody Credentials c){return service.issueToken(c.username(),c.password());}
 public record Credentials(@NotBlank @Size(min=3,max=64) String username,@NotBlank @Size(min=12,max=72) String password){}
}
