import http from 'k6/http';
import { check, sleep } from 'k6';

export const options = {
    stages: [
        { duration: '5s', target: 20 },  // Ramp up to 20 virtual users
        { duration: '10s', target: 50 }, // Maintain 50 virtual users
        { duration: '5s', target: 0 },   // Ramp down to 0
    ],
    thresholds: {
        http_req_failed: ['rate<0.01'],   // Request failure rate should be less than 1%
        http_req_duration: ['p(95)<500'], // 95% of requests should complete under 500ms
    },
};

export default function () {
    const url = 'http://localhost:8080/orders';
    
    // We send order requests for "cust_load_test" using a card payment method.
    // Each request attempts to buy 1 unit of product "SKU_IPHONE_15".
    const payload = JSON.stringify({
        customerId: 'cust_load_test',
        paymentMethod: 'CARD',
        items: [
            {
                productId: 'SKU_IPHONE_15',
                quantity: 1,
                price: 999.00
            }
        ]
    });

    const params = {
        headers: {
            'Content-Type': 'application/json',
        },
    };

    const res = http.post(url, payload, params);

    check(res, {
        'status is 202': (r) => r.status === 202 || r.status === 200,
        'response contains orderId': (r) => r.json().hasOwnProperty('orderId'),
    });

    // Pause briefly between iterations (e.g., 100ms) to simulate user pacing
    sleep(0.1);
}
