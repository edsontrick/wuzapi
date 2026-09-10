# voip — núcleo de chamadas de voz (porte do WaCalls)

Origem: https://github.com/JotaDev66/WaCalls — versão **v1.0.0**, commit
`edeb31f` (“chore(release): promote develop to main for v1.0.0”), licença **MIT**
(cópia em `LICENSE.WaCalls`).

Mapeamento de diretórios (os arquivos são cópias idênticas, só com o import
path trocado de `wacalls/internal/...` para `wuzapi/voip/...`):

| WaCalls                      | aqui              |
|------------------------------|-------------------|
| internal/voip/call           | voip/call         |
| internal/voip/core           | voip/core         |
| internal/voip/media (+mlow)  | voip/media        |
| internal/voip/signaling      | voip/signaling    |
| internal/voip/transport      | voip/transport    |
| internal/voip/wanode         | voip/wanode       |
| internal/wa                  | voip/wa           |
| cmd/server/bridge.go         | voip/bridge       |

A integração com o wuzapi (um `CallManager` por sessão, roteamento dos nós
`<call>` recebidos, webhooks `CallRinging`/`CallActive`/`CallEnded`, rotas
`/call/*`, SSE e a página `/call-test`) fica fora deste diretório, em
`calls.go` / `calls_handlers.go` na raiz — assim dá para atualizar `voip/`
a partir do upstream com um `cp -R` + `sed` nos imports.

Para atualizar:

```sh
cp -R $WACALLS/internal/voip/{call,core,media,signaling,transport,wanode} voip/
cp -R $WACALLS/internal/wa voip/wa
find voip -name '*.go' -exec sed -i '' \
  -e 's#"wacalls/internal/voip/#"wuzapi/voip/#g' \
  -e 's#"wacalls/internal/wa"#"wuzapi/voip/wa"#g' {} +
```
