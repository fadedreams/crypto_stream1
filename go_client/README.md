m@debian:~/goprj/grpc_binance/go2/rust_client$ curl -X GET "http://localhost:8086/api/v2/orgs" \
  -H "Authorization: Token SRk3oQg126NZ1AbVP5-gDm7arMi7Qyqmgqk_3sM1vhJdh43dMXpbIOrW3jQLPkHaJhcE0hzW6tuFejSb-IBwpg==" \
  -H "Content-Type: application/json"


curl -X GET "http://localhost:8086/api/v2/buckets" \
-H "Authorization: Token SRk3oQg126NZ1AbVP5-gDm7arMi7Qyqmgqk_3sM1vhJdh43dMXpbIOrW3jQLPkHaJhcE0hzW6tuFejSb-IBwpg=="


curl -X POST "http://localhost:8086/api/v2/query?org=617963b4cd843ddc" \
-H "Authorization: Token SRk3oQg126NZ1AbVP5-gDm7arMi7Qyqmgqk_3sM1vhJdh43dMXpbIOrW3jQLPkHaJhcE0hzW6tuFejSb-IBwpg==" \
-H "Content-Type: application/vnd.flux" \
-d 'from(bucket:"bucket1") |> range(start: -1h)'

