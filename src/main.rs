use tokio::sync::Mutex;
use warp::ws::{Message, WebSocket};
use std::sync::Arc;
use futures_util::stream::StreamExt; // Para el método `split`
use warp::Filter; // Para el trait `Filter` necesario para `map()`

type Clients = Arc<Mutex<Vec<tokio::sync::mpsc::Sender<Message>>>>;

#[tokio::main]
async fn main() {
    let clients: Clients = Arc::new(Mutex::new(Vec::new()));

    // Servir la ruta de WebSocket
    warp::serve(
        warp::path("ws")
            .and(warp::ws()) // Aquí agregamos la parte de WebSocket
            .map(move |ws: warp::ws::Ws| {
                // Asegurarse de que `clients` se clone en cada iteración
                let clients = clients.clone(); 

                ws.on_upgrade(move |socket: WebSocket| {
                    // Hacer que este bloque sea asincrónico
                    let (_, mut ws_rx) = socket.split(); // Eliminamos ws_tx

                    // Agregar al cliente a la lista de clientes
                    let clients = clients.clone();
                    tokio::spawn(async move {
                        let (tx, _rx) = tokio::sync::mpsc::channel(32); // Eliminamos _rx si no se usa
                        clients.lock().await.push(tx);

                        // Escuchar mensajes desde los clientes
                        while let Some(result) = ws_rx.next().await {
                            if let Ok(msg) = result {
                                if let Ok(text) = msg.to_str() {
                                    // Aquí se envían los mensajes a los demás clientes
                                    let clients = clients.lock().await;
                                    for client in clients.iter() {
                                        let _ = client.send(Message::text(text.to_string())).await;
                                    }
                                }
                            }
                        }
                    });

                    // Este bloque es asincrónico y necesita devolver un futuro vacío
                    async { () }
                })
            })
    )
    .run(([127, 0, 0, 1], 3030))
    .await;
}
