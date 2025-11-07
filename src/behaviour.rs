pub trait Behaviour {
    type Out;
    type Ctx;
    fn behaviour(&self, ctx: Self::Ctx) -> Self::Out;
}
