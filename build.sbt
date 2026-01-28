ThisBuild / version := "0.1.0-SNAPSHOT"

ThisBuild / scalaVersion := "3.7.4"

lazy val root = (project in file("."))
  .settings(
    name := "free-cache",
    scalacOptions ++= Seq(
      "-Xkind-projector"
    ),
    libraryDependencies ++= Seq(
      "org.typelevel" %% "cats-core" % "2.13.0",
      "org.typelevel" %% "cats-free" % "2.13.0",
      "org.typelevel" %% "cats-effect" % "3.6.3",
      "org.tpolecat" %% "doobie-core" % "1.0.0-RC11"
    )
  )
