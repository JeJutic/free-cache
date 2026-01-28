package connectionio

import cats.~>
import cats.effect.{ExitCode, IO, IOApp, Ref}
import cats.effect.std.MapRef
import cats.free.Free
import cats.implicits.toFlatMapOps
import cats.syntax.applicative.*
import cats.syntax.show.*
import doobie.ConnectionIO
import doobie.implicits.toConnectionIOOps
import doobie.util.transactor.Transactor

import scala.deriving.Mirror
import scala.compiletime.{erasedValue, summonInline}

final case class RequestId(requestId: String) extends AnyVal

sealed trait AppOp[A]

sealed trait DbOp[A]

val dbToConnectionIO: DbOp ~> ConnectionIO = ???

// 1. op should be idempotent, because write in DB by the end of op can fail
// 2. op can be replaced with result of computation of an equal (in terms of KeySerializer) op
object AppOp {
  sealed trait Cacheable[A] extends AppOp[A]

  final case class GetValue(requestId: RequestId) extends Cacheable[Int]

  final case class PutValue(value: Int) extends Cacheable[Unit]

  final case class AskServiceA(request: Int) extends Cacheable[Int]

  final case class AskServiceB(requestId: RequestId) extends Cacheable[Unit]

  final case class LiftDb[A](dbOp: DbOp[A]) extends Cacheable[A]

  // note that io should be not only idempotent as all ops are, but also it can be called after a later stage
  // (if the previous run has failed on it)
  final case class LiftIdempotent[A](io: IO[A]) extends AppOp[A]
}

def program(requestId: RequestId): Free[AppOp, Int] =
  for {
    value <- Free.liftF(AppOp.GetValue(requestId))
    response <- Free.liftF(AppOp.AskServiceA(request = value)) // let service A be a pure function
    _ <- Free.liftF(AppOp.PutValue(response))
    _ <- Free.liftF(AppOp.AskServiceB(requestId))
    finalValue <- Free.liftF(AppOp.GetValue(RequestId(requestId.requestId + "1")))
    _ <- Free.liftF(AppOp.LiftIdempotent(IO.println(s"Execution finished $finalValue")))
  } yield finalValue

val transactor: Transactor[IO] = ???

def test: IO[Unit] =
  for {
    mapRef: MapRef[IO, String, Option[SavedValue]] <- MapRef[IO, String, SavedValue]

    storedValue: Ref[IO, Int] <- Ref.of[IO, Int](0)
    serviceBShouldFail: Ref[IO, Boolean] <- Ref.of[IO, Boolean](true)

    noCacheFunctionK: (AppOp ~> IO) = new ~>[AppOp, IO] {
      override def apply[A](fa: AppOp[A]): IO[A] = fa match {
        case AppOp.GetValue(_)     => storedValue.get
        case AppOp.PutValue(value) => storedValue.set(value)
        case AppOp.AskServiceA(0)  => 1.pure
        case AppOp.AskServiceA(_)  => 2.pure
        case AppOp.AskServiceB(_)  =>
          serviceBShouldFail
            .getAndSet(false)
            .ifM(IO.raiseError(new RuntimeException {}), IO.pure(()))
        case AppOp.LiftDb(dbOp)       => dbToConnectionIO(dbOp).transact(transactor)(using ???)
        case AppOp.LiftIdempotent(io) => io
      }
    }

    programNoCache: IO[Int] = program(RequestId("whatever")).foldMap(noCacheFunctionK)

    _ <- programNoCache.attempt
    _ <- programNoCache.attempt // oops 2

    // reinitializing
    _ <- storedValue.set(0)
    _ <- serviceBShouldFail.set(true)

    checkInDb = (serializedAppOp: String) => ??? : IO[Option[SavedValue]]
    saveInDb = (serializedAppOp: String, value: SavedValue) => ??? : ConnectionIO[Unit]

    withCacheFunctionK: (AppOp ~> IO) = new ~>[AppOp, IO] {
      override def apply[A](fa: AppOp[A]): IO[A] =
        fa match {
          case fa: AppOp.Cacheable[A] =>
            val serializedFa = implicitly[KeySerializer[AppOp.Cacheable[A]]].apply(fa)
            val codec = cacheableCodec(fa)
            checkInDb(serializedFa).flatMap {
              case Some(savedValue) => codec.deserializer(savedValue).pure[IO]
              case None             =>
                fa match {
                  case AppOp.LiftDb(dbOp) =>
                    dbToConnectionIO(dbOp)
                      .flatTap { a =>
                        saveInDb(serializedFa, codec.serializer(a))
                      }
                      .transact[IO](transactor)(using ???)
                  case fa =>
                    noCacheFunctionK(fa).flatTap { a =>
                      saveInDb(serializedFa, codec.serializer(a)).transact[IO](transactor)(using ???)
                    }
                }
            }
          case AppOp.LiftIdempotent(io) => noCacheFunctionK(fa)
        }
    }

    programWithCache: IO[Int] = program(RequestId("requestId")).foldMap(withCacheFunctionK)

    _ <- programWithCache.attempt
    _ <- programWithCache.attempt // 1, as expected
  } yield ()

trait KeySerializer[A] {
  def apply(a: A): String
}

object KeySerializer {
  inline def summonInstances[T, Elems <: Tuple]: List[KeySerializer[?]] =
    inline erasedValue[Elems] match {
      case _: (elem *: elems) => summonInline[KeySerializer[elem]] :: summonInstances[T, elems]
      case _: EmptyTuple      => Nil
    }

  def deriveSum[T](s: Mirror.SumOf[T], elems: => List[KeySerializer[?]]): KeySerializer[T] =
    (a: T) => elems(s.ordinal(a)).asInstanceOf[KeySerializer[Any]].apply(a)

  inline def derived[T](using m: Mirror.Of[T]): KeySerializer[T] = {
    lazy val elemInstances = summonInstances[T, m.MirroredElemTypes]
    inline m match {
      case s: Mirror.SumOf[T] => deriveSum(s, elemInstances)
    }
  }
}

given KeySerializer[AppOp.GetValue] = { case AppOp.GetValue(requestId) =>
  s"GetValue(${requestId.requestId}):Int"
}

given KeySerializer[AppOp.PutValue] = { case AppOp.PutValue(value) =>
  s"PutValue($value):Unit"
}

given KeySerializer[AppOp.AskServiceA] = { case AppOp.AskServiceA(request) =>
  s"AskServiceA($request):Int"
}

given KeySerializer[AppOp.AskServiceB] = { case AppOp.AskServiceB(requestId) =>
  s"AskServiceB(${requestId.requestId}):Unit"
}

given [A] => KeySerializer[DbOp[A]] = ???

given [A] => KeySerializer[AppOp.LiftDb[A]] = { case AppOp.LiftDb(dbOp) =>
  s"LiftDb(${summon[KeySerializer[DbOp[A]]].apply(dbOp)}):A"
}

given [A] => KeySerializer[AppOp.Cacheable[A]] = KeySerializer.derived

final case class SavedValue(value: String) extends AnyVal

trait Serializer[A] {
  def apply(a: A): SavedValue
}

trait Deserializer[A] {
  def apply(savedValue: SavedValue): A
}

// deserializer . serializer = identity
trait Codec[A] {
  def serializer: Serializer[A]

  def deserializer: Deserializer[A]
}

given Codec[Int] = new Codec[Int] {
  override def serializer: Serializer[Int] = a => SavedValue(a.show)

  override def deserializer: Deserializer[Int] = _.value.toInt
}

given Codec[Unit] = new Codec[Unit] {
  override def serializer: Serializer[Unit] = _ => SavedValue("whatever")

  override def deserializer: Deserializer[Unit] = _ => ()
}

val cacheableDbOp: DbOp ~> Codec = ???

val cacheableCodec: AppOp.Cacheable ~> Codec = new ~>[AppOp.Cacheable, Codec] {
  override def apply[A](fa: AppOp.Cacheable[A]): Codec[A] = fa match {
    case AppOp.GetValue(requestId)    => summon
    case AppOp.PutValue(value)        => summon
    case AppOp.AskServiceA(request)   => summon
    case AppOp.AskServiceB(requestId) => summon
    case AppOp.LiftDb(dbOp)           => cacheableDbOp(dbOp)
  }
}

final class App extends IOApp {
  override def run(args: List[String]): IO[ExitCode] =
    test *> ExitCode.Success.pure
}
