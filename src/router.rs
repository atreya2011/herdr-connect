use crate::herdr::{AgentSnapshot, Layout, Sent};
use crate::{Hc, Host, Rex};

pub type Bridge = Router<Hc, Rex>;

#[must_use]
pub const fn bridge() -> Bridge {
    Router { a: Hc, b: Rex }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Router<A, B> {
    a: A,
    b: B,
}

fn owns<H: Host>(id: &str) -> bool {
    H::is_space_id(id) || H::is_tab_id(id) || H::is_terminal_id(id)
}

enum Owner<'a, A, B> {
    A(&'a A),
    B(&'a B),
}

impl<A: Host, B: Host> Router<A, B> {
    fn owner(&self, id: &str) -> Result<Owner<'_, A, B>, String> {
        if owns::<A>(id) {
            Ok(Owner::A(&self.a))
        } else if owns::<B>(id) {
            Ok(Owner::B(&self.b))
        } else {
            Err(format!("no host owns id {id}"))
        }
    }
}

macro_rules! route {
    ($self:ident, $id:expr, $host:ident => $call:expr) => {
        match $self.owner($id)? {
            Owner::A($host) => $call,
            Owner::B($host) => $call,
        }
    };
}

fn merged(mut first: Layout, second: Layout) -> Layout {
    first.spaces.extend(second.spaces);
    first.tabs.extend(second.tabs);
    first
}

impl<A: Host, B: Host> Host for Router<A, B> {
    type Subscription = (A::Subscription, B::Subscription);

    fn is_space_id(id: &str) -> bool {
        A::is_space_id(id) || B::is_space_id(id)
    }

    fn is_tab_id(id: &str) -> bool {
        A::is_tab_id(id) || B::is_tab_id(id)
    }

    fn is_terminal_id(id: &str) -> bool {
        A::is_terminal_id(id) || B::is_terminal_id(id)
    }

    fn short_id(id: &str) -> String {
        if owns::<B>(id) {
            B::short_id(id)
        } else {
            A::short_id(id)
        }
    }

    fn terminal_from_env() -> Result<Option<String>, String> {
        A::terminal_from_env()?.map_or_else(B::terminal_from_env, |terminal| Ok(Some(terminal)))
    }

    fn layout(&self) -> Result<Layout, String> {
        Ok(merged(self.a.layout()?, self.b.layout()?))
    }

    fn topology(&self) -> Result<(Vec<AgentSnapshot>, Layout), String> {
        let (mut agents, first) = self.a.topology()?;
        let (more, second) = self.b.topology()?;
        agents.extend(more);
        Ok((agents, merged(first, second)))
    }

    fn read_screen(&self, terminal: &str) -> Result<String, String> {
        route!(self, terminal, host => host.read_screen(terminal))
    }

    async fn subscribe(&self) -> Result<Self::Subscription, String> {
        Ok((self.a.subscribe().await?, self.b.subscribe().await?))
    }

    async fn next_doorbell(subscription: &mut Self::Subscription) -> Result<(), String> {
        let (a, b) = subscription;
        tokio::select! {
            result = A::next_doorbell(a) => result,
            result = B::next_doorbell(b) => result,
        }
    }

    fn send(&self, terminal: &str, text: &str, force: bool) -> Result<Sent, String> {
        route!(self, terminal, host => host.send(terminal, text, force))
    }

    fn keys(&self, terminal: &str, keys: &[&str]) -> Result<(), String> {
        route!(self, terminal, host => host.keys(terminal, keys))
    }

    fn turn(&self, terminal: &str) -> Result<(Option<String>, u64), String> {
        route!(self, terminal, host => host.turn(terminal))
    }

    fn interrupt(&self, terminal: &str) -> Result<(), String> {
        route!(self, terminal, host => host.interrupt(terminal))
    }

    fn rename_tab(&self, tab_id: &str, label: &str) -> Result<(), String> {
        route!(self, tab_id, host => host.rename_tab(tab_id, label))
    }

    fn rename_space(&self, space_id: &str, label: &str) -> Result<(), String> {
        route!(self, space_id, host => host.rename_space(space_id, label))
    }

    fn close_tab(&self, tab_id: &str) -> Result<(), String> {
        route!(self, tab_id, host => host.close_tab(tab_id))
    }

    fn close_space(&self, space_id: &str) -> Result<(), String> {
        route!(self, space_id, host => host.close_space(space_id))
    }

    async fn name_tab(&self, tab_id: &str, name: &str) -> Result<(), String> {
        route!(self, tab_id, host => host.name_tab(tab_id, name).await)
    }
}
